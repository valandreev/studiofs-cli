use super::namespace::{
    DeferredNamespaceInner, DeferredNamespaceKey, DeferredNamespaceOp, DeferredNamespaceProgress,
    DeferredNamespaceState, DeferredNamespaceWait,
};
use super::scratch_auto_promote::FreezeScratchSubtreeOutcome;
use super::{
    ATTR_CACHE_TTL, AccessLevel, Arc, ChunkId, DEFAULT_CHUNK_SIZE, DentryCacheValue,
    DirAccessEntry, DirEntry, FileSessionOperation, FileType, Ino, InodeAttr,
    InodeIncarnationState, Instant, LocalSyncPolicy, MetaError, NamespacePathStyle,
    PendingIncarnation, ResolvedSliceSource, SetattrArgs, SliceId, SliceOrder, SliceRange,
    SliceRecord, StudioVfs, UnlinkTarget, VfsError, VfsForegroundWriteOp, VfsForegroundWriteTimer,
    VfsMeta, VfsResult, VfsUploadState, block_index_from_offset, chunk_start_offset, debug, error,
    info, offset_within_block, run_local_cache_io_blocking, validate_name, warn,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::time::Duration;
use studiofs_cache::local::LocalPayloadPut;
use studiofs_meta::TimeSpec;
use studiofs_meta::engine::NamespaceMutation;
use studiofs_meta::schema::PayloadRefState;
use tracing::trace;

struct FailedDeferredCreate {
    index: usize,
    invalid_parent: Option<Ino>,
    degrade: bool,
}

struct TruncateMutation {
    removed_objects: Vec<(u32, u64)>,
    restore_slices: ChunkSliceBatch,
    installed_pending_tail_block: Option<u32>,
}

type ChunkSliceBatch = Vec<(ChunkId, Vec<SliceRecord>)>;
type RemovedObjectList = Vec<(u32, u64)>;
pub(super) const NAMESPACE_INODE_BATCH: u32 = 4096;
const DEFERRED_NAMESPACE_MAX_RETRIES: u8 = 3;
pub(super) const DEFERRED_NAMESPACE_BATCH_MAX_OPERATIONS: usize = 256;
const DEFERRED_NAMESPACE_BATCH_LINGER_DELAY: Duration = Duration::from_millis(10);
pub(super) const DEFERRED_NAMESPACE_BACKLOG_MAX_OPERATIONS: usize = 4096;
const DEFERRED_NAMESPACE_BACKLOG_MAX_BYTES: usize = 1024 * 1024;
const RMDIR_SETTLE_RETRY_ATTEMPTS: u16 = 80;
const RMDIR_INFLIGHT_RETRY_DELAY: Duration = Duration::from_millis(25);
const RMDIR_CLEANUP_RETRY_ATTEMPTS: u16 = 200;

/// Registers a waiting barrier for its lifetime, including cancellation.
struct DeferredNamespaceBarrierWaiter<'a> {
    deferred: &'a DeferredNamespaceState,
}

impl<'a> DeferredNamespaceBarrierWaiter<'a> {
    fn register(deferred: &'a DeferredNamespaceState) -> Self {
        deferred.barrier_waiters.fetch_add(1, Ordering::AcqRel);
        // Wake a background drainer lingering for more admissions.
        deferred.notify.notify_waiters();
        Self { deferred }
    }
}

impl Drop for DeferredNamespaceBarrierWaiter<'_> {
    fn drop(&mut self) {
        self.deferred.barrier_waiters.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
std::thread_local! {
    static RMDIR_AFTER_DANGLING_SNAPSHOT_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(not(target_os = "macos"))]
fn setattr_args_are_size_only(args: &SetattrArgs) -> bool {
    args.size.is_some()
        && args.mode.is_none()
        && args.uid.is_none()
        && args.gid.is_none()
        && args.atime.resolve().is_none()
        && args.mtime.resolve().is_none()
        && args.crtime.resolve().is_none()
        && args.win_attrs.is_none()
}

fn handle_backed_growth_may_defer_strict_flush(
    fh: Option<u64>,
    new_size: u64,
    old_size: u64,
    args: &SetattrArgs,
) -> bool {
    #[cfg(target_os = "macos")]
    {
        let _ = (fh, new_size, old_size, args);
        // WinFSP returns fresh FileInfo from the size callback and bounds its
        // file-info cache. macFUSE can keep a stale vnode EOF after sparse
        // growth, so publish metadata-only size changes before replying.
        false
    }
    #[cfg(not(target_os = "macos"))]
    {
        fh.is_some() && new_size > old_size && setattr_args_are_size_only(args)
    }
}

struct ScratchCreateSpec<'a> {
    parent: Ino,
    name: &'a [u8],
    kind: FileType,
    uid: u32,
    gid: u32,
    mode: u16,
}

impl StudioVfs {
    fn observe_metadata_commit<T>(&self, operation: impl FnOnce() -> VfsResult<T>) -> VfsResult<T> {
        let started = Instant::now();
        let result = operation();
        self.record_metadata_commit_observability(started.elapsed(), result.is_ok());
        result
    }

    fn observe_namespace_inode_allocation<T>(
        &self,
        operation: impl FnOnce() -> studiofs_meta::MetaResult<T>,
    ) -> VfsResult<T> {
        let started = Instant::now();
        let result = operation();
        self.record_namespace_inode_allocation_observability(started.elapsed());
        Ok(result?)
    }

    fn observe_namespace_mutation<T>(
        &self,
        operation: impl FnOnce() -> studiofs_meta::MetaResult<T>,
    ) -> VfsResult<T> {
        let started = Instant::now();
        let result = operation();
        self.record_namespace_mutation_observability(started.elapsed());
        Ok(result?)
    }

    fn runtime_stats_entry_exists_error(parent: Ino, name: &[u8]) -> VfsError {
        VfsError::Meta(MetaError::EntryExists {
            parent,
            name: String::from_utf8_lossy(name).into_owned(),
        })
    }

    pub(super) fn runtime_stats_access_denied_error() -> VfsError {
        VfsError::Meta(MetaError::AccessDenied {
            ino: super::RUNTIME_STATS_FILE_INO,
            principal: "runtime-stats-surface".to_string(),
            required: AccessLevel::ReadWrite,
            actual: AccessLevel::ReadOnly,
        })
    }

    pub(super) fn check_projected_destination(&self, parent: Ino, name: &[u8]) -> VfsResult<()> {
        if let Some(projections) = self.projections() {
            projections.check_destination(self, parent, name)?;
        }
        Ok(())
    }

    fn reject_reserved_entry_creation(&self, parent: Ino, name: &[u8]) -> VfsResult<()> {
        if self.is_runtime_stats_file_name(parent, name) {
            return Err(Self::runtime_stats_entry_exists_error(parent, name));
        }
        self.check_projected_destination(parent, name)
    }

    pub(super) fn reject_runtime_stats_entry_mutation(
        &self,
        parent: Ino,
        name: &[u8],
    ) -> VfsResult<()> {
        if self.is_runtime_stats_file_name(parent, name) {
            return Err(Self::runtime_stats_access_denied_error());
        }
        Ok(())
    }

    /// Update inode metadata fields without an open-file handle context.
    ///
    /// This is the handle-free entry point for setattr operations and delegates to
    /// `setattr_with_handle` with no handle.
    pub fn setattr(&self, ino: Ino, args: SetattrArgs) -> VfsResult<InodeAttr> {
        self.setattr_with_handle(None, ino, args)
    }

    /// Reserve the next inode from a shared batch, refilling it with one metadata allocation
    /// when exhausted. The reservation lock serializes refill so concurrent callers cannot
    /// overlap or discard durable inode ranges.
    pub(super) fn reserve_namespace_ino(&self) -> VfsResult<Ino> {
        let mut reserved_inos = self.state.namespace.deferred.reserved_inos.lock();
        loop {
            if let Some(ino) = reserved_inos.pop_front() {
                return Ok(ino);
            }

            let inos = self.observe_namespace_inode_allocation(|| {
                self.sync_meta().next_inode_ids(NAMESPACE_INODE_BATCH)
            })?;
            if inos.is_empty() {
                return Err(VfsError::Other("allocated inode batch is empty".into()));
            }
            reserved_inos.extend(inos);
        }
    }

    fn return_reserved_namespace_ino(&self, ino: Ino) {
        self.state
            .namespace
            .deferred
            .reserved_inos
            .lock()
            .push_front(ino);
    }

    fn deferred_namespace_error(&self, ino: Ino) -> Option<Arc<str>> {
        self.state
            .namespace
            .deferred
            .inner
            .lock()
            .errors
            .get(&ino)
            .cloned()
    }

    pub(super) fn ensure_no_deferred_namespace_error(&self, ino: Ino) -> VfsResult<()> {
        if let Some(error) = self.deferred_namespace_error(ino) {
            return Err(VfsError::Other(format!(
                "deferred namespace metadata commit failed for inode {ino}: {error}"
            )));
        }
        Ok(())
    }

    fn deferred_namespace_lookup(&self, parent: Ino, name: &[u8]) -> Option<InodeAttr> {
        let key = DeferredNamespaceKey::new(parent, name);
        let ino = self
            .state
            .namespace
            .deferred
            .inner
            .lock()
            .entries
            .get(&key)
            .copied()?;
        self.deferred_namespace_attr(ino)
    }

    /// Apply a committed link count change to local attributes that answer
    /// getattr before metadata: dirty writer state and a lingering attr-only
    /// setattr. `ctime` is the committed inode ctime when the inode survives.
    pub(super) fn record_committed_link_change(&self, ino: Ino, nlink: u32, ctime: Option<i64>) {
        let apply = |attr: &mut InodeAttr| {
            attr.nlink = nlink;
            if let Some(ctime) = ctime {
                attr.ctime = ctime;
            }
        };
        if let Some(dirty_attr) = self.state.namespace.dirty_attrs.lock().get_mut(&ino) {
            apply(dirty_attr);
        }
        if let Some(deferred_attr) = self
            .state
            .namespace
            .deferred
            .inner
            .lock()
            .attrs
            .get_mut(&ino)
        {
            apply(deferred_attr);
        }
    }

    /// Remove the dirty attr that captured the just-published `content_epoch`.
    ///
    /// A lingering attr-only setattr answers getattr from its enqueue-time
    /// snapshot once no dirty attr shadows it, so the retired dirty attr becomes
    /// that snapshot, with the upload state of `published` for the same epoch.
    /// Returns whether a dirty attr was present, whether the matching one was
    /// retired, and a newer dirty attr to keep.
    pub(super) fn retire_published_dirty_attr(
        &self,
        ino: Ino,
        content_epoch: u64,
        published: Option<&InodeAttr>,
    ) -> (bool, bool, Option<InodeAttr>) {
        // Same order as `enqueue_deferred_namespace_op`: deferred, then dirty attrs.
        let mut deferred = self.state.namespace.deferred.inner.lock();
        let mut dirty_attrs = self.state.namespace.dirty_attrs.lock();
        let retired = match dirty_attrs.get(&ino) {
            None => (false, false, None),
            Some(current) if current.content_epoch > content_epoch => {
                (true, false, Some(current.clone()))
            }
            Some(current) if current.content_epoch < content_epoch => (true, false, None),
            Some(_) => {
                if let (Some(deferred_attr), Some(retired)) =
                    (deferred.attrs.get_mut(&ino), dirty_attrs.remove(&ino))
                {
                    *deferred_attr = retired;
                }
                (true, true, None)
            }
        };
        if let Some(published) = published
            && let Some(deferred_attr) = deferred
                .attrs
                .get_mut(&ino)
                .filter(|attr| attr.content_epoch == published.content_epoch)
        {
            deferred_attr.committed_size = published.committed_size;
            deferred_attr.committed_content_epoch = published.committed_content_epoch;
            deferred_attr.upload_state = published.upload_state;
        }
        retired
    }

    pub(super) fn deferred_namespace_attr(&self, ino: Ino) -> Option<InodeAttr> {
        if !self
            .state
            .namespace
            .deferred
            .inner
            .lock()
            .attrs
            .contains_key(&ino)
        {
            return None;
        }

        // Snapshot dirty EOF before namespace settlement and materialization can retire it.
        let dirty_attr = self.peek_dirty_attr(ino);
        self.state
            .namespace
            .deferred
            .inner
            .lock()
            .attrs
            .get(&ino)
            .cloned()
            .map(|attr| dirty_attr.unwrap_or(attr))
    }

    /// Overlay the parent updates of pending deferred creates on a directory attribute.
    ///
    /// Same-mount reads see an accepted create's parent `nlink`, `mtime`, and
    /// `ctime` before the deferred batch commits them.
    pub(super) fn with_deferred_parent_updates(&self, mut attr: InodeAttr) -> InodeAttr {
        if attr.kind == FileType::Directory {
            self.state
                .namespace
                .deferred
                .inner
                .lock()
                .apply_parent_update(&mut attr);
        }
        attr
    }

    fn deferred_namespace_op_estimated_bytes(op: &DeferredNamespaceOp) -> usize {
        std::mem::size_of::<DeferredNamespaceOp>()
            + match op {
                DeferredNamespaceOp::CreateFile { name, .. }
                | DeferredNamespaceOp::CreateDir { name, .. } => name.len(),
                DeferredNamespaceOp::SetAttr { .. } => 0,
            }
    }

    fn deferred_namespace_admission_error(
        &self,
        inner: &DeferredNamespaceInner,
        op_bytes: usize,
    ) -> Option<VfsError> {
        if self
            .state
            .namespace
            .deferred
            .degraded
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Some(VfsError::MetadataPersistenceDegraded);
        }
        if inner.backlog_operations >= DEFERRED_NAMESPACE_BACKLOG_MAX_OPERATIONS
            || op_bytes > DEFERRED_NAMESPACE_BACKLOG_MAX_BYTES
            || inner.backlog_bytes.saturating_add(op_bytes) > DEFERRED_NAMESPACE_BACKLOG_MAX_BYTES
        {
            return Some(VfsError::WouldBlock);
        }
        None
    }

    fn ensure_deferred_namespace_admission(&self, op_bytes: usize) -> VfsResult<()> {
        let inner = self.state.namespace.deferred.inner.lock();
        if let Some(error) = self.deferred_namespace_admission_error(&inner, op_bytes) {
            return Err(error);
        }
        Ok(())
    }

    pub(super) fn enqueue_deferred_namespace_op(
        &self,
        key: Option<DeferredNamespaceKey>,
        attr: InodeAttr,
        op: DeferredNamespaceOp,
    ) -> VfsResult<()> {
        let op_bytes = Self::deferred_namespace_op_estimated_bytes(&op);
        let mut attr = attr;
        let mut op = op;
        {
            let mut inner = self.state.namespace.deferred.inner.lock();
            let error_ino = match &op {
                DeferredNamespaceOp::CreateFile { parent, .. }
                | DeferredNamespaceOp::CreateDir { parent, .. } => *parent,
                DeferredNamespaceOp::SetAttr { attr, .. } => attr.ino,
            };
            // A demotion can commit after the caller classified this as tracked.
            if self.is_scratch_inode(error_ino)? {
                return Err(MetaError::TargetChanged.into());
            }
            if let Some(error) = inner.errors.get(&error_ino) {
                return Err(VfsError::Other(format!(
                    "deferred namespace metadata commit failed for inode {error_ino}: {error}"
                )));
            }
            if let Some(key) = key.as_ref()
                && inner.entries.contains_key(key)
            {
                return Err(VfsError::Meta(MetaError::EntryExists {
                    parent: key.parent,
                    name: String::from_utf8_lossy(&key.name).into_owned(),
                }));
            }
            if let Some(error) = self.deferred_namespace_admission_error(&inner, op_bytes) {
                return Err(error);
            }
            let mut dirty_attrs = self.state.namespace.dirty_attrs.lock();
            if let DeferredNamespaceOp::SetAttr {
                attr: op_attr,
                args,
            } = &mut op
                && args.size.is_none()
                && let Some(current) = dirty_attrs.get(&attr.ino)
            {
                attr = current.clone();
                if args.apply_attr_only(&mut attr) {
                    attr.touch_ctime();
                }
                *op_attr = attr.clone();
            }
            dirty_attrs.insert(attr.ino, attr.clone());
            if let Some(key) = key {
                inner.entries.insert(key, attr.ino);
            }
            inner.attrs.insert(attr.ino, attr.clone());
            inner.errors.remove(&attr.ino);
            inner.admit_pending_inode(attr.ino);
            if let Some(parent) = op.created_parent() {
                inner.record_parent_update(parent, &attr);
            }
            inner.queue.push_back(op);
            inner.admitted_operations += 1;
            inner.backlog_operations += 1;
            inner.backlog_bytes += op_bytes;
        }
        self.state.namespace.deferred.notify.notify_waiters();
        Ok(())
    }

    fn pop_deferred_namespace_batch(
        &self,
        max_operations: usize,
        cutoff: Option<u64>,
        batch: &mut Vec<DeferredNamespaceOp>,
    ) {
        let mut inner = self.state.namespace.deferred.inner.lock();
        let remaining_before_cutoff = cutoff.map(|cutoff| {
            cutoff
                .saturating_sub(inner.settled_operations)
                .saturating_sub(batch.len() as u64)
                .try_into()
                .unwrap_or(usize::MAX)
        });
        let count = inner
            .queue
            .len()
            .min(max_operations)
            .min(remaining_before_cutoff.unwrap_or(usize::MAX));
        batch.extend(inner.queue.drain(..count));
    }

    fn complete_deferred_namespace_op(&self, op: &DeferredNamespaceOp, committed_attr: &InodeAttr) {
        let ino = op.ino();
        {
            let mut inner = self.state.namespace.deferred.inner.lock();
            match op {
                DeferredNamespaceOp::CreateFile { parent, name, .. }
                | DeferredNamespaceOp::CreateDir { parent, name, .. } => {
                    inner
                        .entries
                        .remove(&DeferredNamespaceKey::new(*parent, name));
                }
                DeferredNamespaceOp::SetAttr { .. } => {}
            }
            Self::settle_deferred_namespace_op_backlog(&mut inner, op);
        }
        self.clear_matching_dirty_attr_if_committed(ino, committed_attr);
        // A committed create changed the parent attributes behind its cached copy.
        self.invalidate_attr_read_cache(std::iter::once(ino).chain(op.created_parent()));
        self.refresh_inode_incarnation_state_from_attr(ino, committed_attr);
        // A rule scan that ran before this commit could not find the entry and dropped its
        // watch; re-announce the committed binding (no-op for non-rule names).
        if let DeferredNamespaceOp::CreateFile { name, .. } = op {
            self.ignore_rules.note_local_entry(
                self.meta.sync_view().as_ref(),
                name,
                Some(ino),
                true,
            );
        }
        self.state.namespace.deferred.notify.notify_waiters();
    }

    fn deferred_namespace_op_depends_on(
        op: &DeferredNamespaceOp,
        abandoned_inodes: &HashSet<Ino>,
    ) -> bool {
        match op {
            DeferredNamespaceOp::CreateFile { parent, .. }
            | DeferredNamespaceOp::CreateDir { parent, .. } => {
                abandoned_inodes.contains(&op.ino()) || abandoned_inodes.contains(parent)
            }
            DeferredNamespaceOp::SetAttr { .. } => abandoned_inodes.contains(&op.ino()),
        }
    }

    fn settle_abandoned_deferred_namespace_op(
        &self,
        inner: &mut DeferredNamespaceInner,
        op: &DeferredNamespaceOp,
        error: &Arc<str>,
        affected_inodes: &mut HashSet<Ino>,
        abandoned_file_inodes: &mut HashSet<Ino>,
        affected_parents: &mut HashSet<Ino>,
    ) {
        let ino = op.ino();
        affected_inodes.insert(ino);
        inner.errors.insert(ino, Arc::clone(error));
        // Every operation for an abandoned inode is abandoned together, so drop its
        // deferred attr now rather than when the backlog settles after the batch.
        inner.attrs.remove(&ino);
        if let Some(parent) = op.created_parent() {
            inner.release_parent_update(parent, ino);
        }
        match op {
            DeferredNamespaceOp::CreateFile { parent, name, .. } => {
                inner
                    .entries
                    .remove(&DeferredNamespaceKey::new(*parent, name));
                self.dentry_cache_invalidate(*parent, name);
                affected_parents.insert(*parent);
                abandoned_file_inodes.insert(ino);
            }
            DeferredNamespaceOp::CreateDir { parent, name, .. } => {
                inner
                    .entries
                    .remove(&DeferredNamespaceKey::new(*parent, name));
                inner.locally_created_dirs.remove(&ino);
                self.dentry_cache_invalidate(*parent, name);
                affected_parents.insert(*parent);
            }
            DeferredNamespaceOp::SetAttr { .. } => {}
        }
    }

    /// Record that `op` left the deferred backlog by committing, failing, or being dropped.
    fn settle_deferred_namespace_op_backlog(
        inner: &mut DeferredNamespaceInner,
        op: &DeferredNamespaceOp,
    ) {
        inner.settle_pending_inode(op.ino());
        if let Some(parent) = op.created_parent() {
            inner.release_parent_update(parent, op.ino());
        }
        inner.backlog_operations = inner.backlog_operations.saturating_sub(1);
        inner.backlog_bytes = inner
            .backlog_bytes
            .saturating_sub(Self::deferred_namespace_op_estimated_bytes(op));
    }

    /// Fail `ops` and their queued dependents, returning how many came from the queue.
    ///
    /// Nothing settles here: a barrier compares the global settled count with
    /// its cutoff, so operations must settle in admission order. `ops` move
    /// into `unsettled` for the drainer to settle after the rest of their batch.
    /// Queued dependents get their error and cleanup now but stay queued, and
    /// the drainer settles them when it pops them behind earlier operations.
    fn abandon_failed_deferred_namespace_batch(
        &self,
        ops: Vec<DeferredNamespaceOp>,
        error: &VfsError,
        unsettled: &mut Vec<DeferredNamespaceOp>,
    ) -> usize {
        let error: Arc<str> = Arc::from(error.to_string());
        let cleanup_owner = self.state.namespace.deferred.upgrade_owner();
        let mut affected_inodes = HashSet::new();
        let mut abandoned_file_inodes = HashSet::new();
        let mut affected_parents = HashSet::new();
        let mut abandoned_inodes: HashSet<_> =
            ops.iter()
                .filter_map(|op| match op {
                    DeferredNamespaceOp::CreateFile { .. }
                    | DeferredNamespaceOp::CreateDir { .. } => Some(op.ino()),
                    DeferredNamespaceOp::SetAttr { .. } => None,
                })
                .collect();
        let mut queued_abandoned = 0;
        {
            let mut inner = self.state.namespace.deferred.inner.lock();
            for op in &ops {
                // The permanent-failure path also passes queued operations an
                // earlier conflict abandoned; keep their original error.
                if !affected_inodes.contains(&op.ino())
                    && Self::deferred_namespace_op_abandoned(&inner, op)
                {
                    continue;
                }
                self.settle_abandoned_deferred_namespace_op(
                    &mut inner,
                    op,
                    &error,
                    &mut affected_inodes,
                    &mut abandoned_file_inodes,
                    &mut affected_parents,
                );
            }
            let queued_operations = inner.queue.len();
            for _ in 0..queued_operations {
                let Some(op) = inner.queue.pop_front() else {
                    break;
                };
                let abandoned_earlier = !affected_inodes.contains(&op.ino())
                    && Self::deferred_namespace_op_abandoned(&inner, &op);
                if !abandoned_earlier
                    && Self::deferred_namespace_op_depends_on(&op, &abandoned_inodes)
                {
                    abandoned_inodes.insert(op.ino());
                    self.settle_abandoned_deferred_namespace_op(
                        &mut inner,
                        &op,
                        &error,
                        &mut affected_inodes,
                        &mut abandoned_file_inodes,
                        &mut affected_parents,
                    );
                    queued_abandoned += 1;
                }
                inner.queue.push_back(op);
            }
            if cleanup_owner.is_some() {
                inner
                    .cleanup_pending
                    .extend(abandoned_file_inodes.iter().copied());
            } else {
                for ino in &abandoned_file_inodes {
                    inner.cleanup_errors.insert(
                        *ino,
                        Arc::from("VFS owner unavailable during abandoned inode cleanup"),
                    );
                }
            }
            self.bump_namespace_for_parents(affected_parents.iter().copied());
        }
        {
            let mut dirty_attrs = self.state.namespace.dirty_attrs.lock();
            for ino in &affected_inodes {
                if !abandoned_file_inodes.contains(ino) {
                    dirty_attrs.remove(ino);
                }
            }
        }
        for ino in abandoned_inodes.difference(&abandoned_file_inodes) {
            self.clear_inode_incarnation(*ino);
        }
        self.invalidate_attr_read_cache(affected_inodes);
        if let Some(vfs) = cleanup_owner {
            let cleanup_inodes: Vec<_> = abandoned_file_inodes.into_iter().collect();
            let cleanup_vfs = Arc::clone(&vfs);
            let shutdown_token = vfs.state.shutdown.background_shutdown_token.clone();
            // The drainer can be called from a write barrier that already owns this gate.
            // Let it return before cleanup waits for Delete, then retire state under that gate.
            vfs.spawn_background_cleanup_task_on(
                &tokio::runtime::Handle::current(),
                async move {
                for ino in cleanup_inodes {
                    let cleanup_result = async {
                        let _session = tokio::select! {
                            _ = shutdown_token.cancelled() => {
                                cleanup_vfs
                                    .state
                                    .namespace
                                    .deferred
                                    .inner
                                    .lock()
                                    .shutdown_skipped_cleanup
                                    .insert(ino);
                                return Err(VfsError::Other(
                                    "shutdown before acquiring Delete gate".to_string(),
                                ));
                            }
                            session = cleanup_vfs
                                .state
                                .file_session
                                .enter_op(ino, FileSessionOperation::Delete) => session,
                        };
                        if let Some(cleanup) =
                            cleanup_vfs.collect_orphan_deleted_inode_cleanup(ino).await?
                        {
                            cleanup_vfs
                                .finalize_deleted_inode_runtime_cleanup(ino, cleanup.removed_ids)
                                .await;
                        }
                        Ok::<_, VfsError>(())
                    }
                    .await;
                    if let Err(error) = &cleanup_result {
                        warn!(ino, error = %error, "failed to clean an abandoned deferred file inode");
                    }
                    {
                        let mut inner = cleanup_vfs.state.namespace.deferred.inner.lock();
                        inner.cleanup_pending.remove(&ino);
                        if let Err(error) = cleanup_result {
                            inner.cleanup_errors.insert(ino, Arc::from(error.to_string()));
                        }
                    }
                    cleanup_vfs.state.namespace.deferred.notify.notify_waiters();
                    cleanup_vfs.state.file_session.gc_if_idle(ino);
                }
                },
            );
        } else if !abandoned_file_inodes.is_empty() {
            error!(
                inodes = ?abandoned_file_inodes,
                "cannot clean abandoned deferred file inodes because the VFS owner is unavailable"
            );
        }
        self.state.namespace.deferred.notify.notify_waiters();
        unsettled.extend(ops);
        queued_abandoned
    }

    /// Return whether `op` was abandoned while queued and stays queued only to settle in order.
    ///
    /// An abandoned inode keeps its error, and admission rejects new operations
    /// for it, so any queued operation whose inode has a stored error is abandoned.
    fn deferred_namespace_op_abandoned(
        inner: &DeferredNamespaceInner,
        op: &DeferredNamespaceOp,
    ) -> bool {
        inner.errors.contains_key(&op.ino())
    }

    /// Move operations abandoned while queued from `batch` into `abandoned`.
    fn take_abandoned_deferred_namespace_ops(
        &self,
        batch: &mut Vec<DeferredNamespaceOp>,
        abandoned: &mut Vec<DeferredNamespaceOp>,
    ) {
        let inner = self.state.namespace.deferred.inner.lock();
        let (stale, live): (Vec<_>, Vec<_>) = std::mem::take(batch)
            .into_iter()
            .partition(|op| Self::deferred_namespace_op_abandoned(&inner, op));
        *batch = live;
        abandoned.extend(stale);
    }

    pub(super) async fn wait_for_deferred_namespace_metadata(&self, ino: Ino) -> VfsResult<()> {
        loop {
            let notified = self.state.namespace.deferred.notify.notified();
            {
                let inner = self.state.namespace.deferred.inner.lock();
                if let Some(error) = inner.errors.get(&ino) {
                    return Err(VfsError::Other(format!(
                        "deferred namespace metadata commit failed for inode {ino}: {error}"
                    )));
                }
                if !inner.pending_inodes.contains_key(&ino) {
                    return Ok(());
                }
            }
            notified.await;
        }
    }

    /// Wait until no deferred namespace metadata remains pending for `ino`.
    ///
    /// Returns [`DeferredNamespaceWait::ShutdownStarted`] when VFS background
    /// shutdown begins first, and a stored commit failure as an error.
    pub async fn wait_for_deferred_namespace_metadata_or_shutdown(
        &self,
        ino: Ino,
    ) -> VfsResult<DeferredNamespaceWait> {
        let shutdown = self.state.shutdown.background_shutdown_token.clone();
        tokio::select! {
            biased;
            () = shutdown.cancelled() => Ok(DeferredNamespaceWait::ShutdownStarted),
            result = self.wait_for_deferred_namespace_metadata(ino) => {
                result.map(|()| DeferredNamespaceWait::Settled)
            }
        }
    }

    /// Capture deferred namespace progress for `ino`, or `None` when nothing is pending.
    pub fn deferred_namespace_metadata_progress(
        &self,
        ino: Ino,
    ) -> Option<DeferredNamespaceProgress> {
        self.state
            .namespace
            .deferred
            .inner
            .lock()
            .pending_inode_progress(ino)
    }

    /// Wait until an operation for the captured inode settles after `progress`.
    ///
    /// Unlike [`Self::wait_for_deferred_namespace_metadata_or_shutdown`], this
    /// returns as soon as one operation for the inode settles, so a caller that
    /// needs only the inode's creation does not wait for later attribute updates.
    pub async fn wait_for_deferred_namespace_progress_or_shutdown(
        &self,
        progress: DeferredNamespaceProgress,
    ) -> VfsResult<DeferredNamespaceWait> {
        let shutdown = self.state.shutdown.background_shutdown_token.clone();
        loop {
            let notified = self.state.namespace.deferred.notify.notified();
            {
                let inner = self.state.namespace.deferred.inner.lock();
                if let Some(error) = inner.errors.get(&progress.ino) {
                    return Err(VfsError::Other(format!(
                        "deferred namespace metadata commit failed for inode {}: {error}",
                        progress.ino
                    )));
                }
                match inner.pending_inode_progress(progress.ino) {
                    None => return Ok(DeferredNamespaceWait::Settled),
                    Some(current) if current != progress => {
                        return Ok(DeferredNamespaceWait::Progressed);
                    }
                    Some(_) => {}
                }
            }
            tokio::select! {
                biased;
                () = shutdown.cancelled() => return Ok(DeferredNamespaceWait::ShutdownStarted),
                () = notified => {}
            }
        }
    }

    pub(super) async fn wait_for_deferred_namespace_cleanup(&self, ino: Ino) -> VfsResult<()> {
        loop {
            let notified = self.state.namespace.deferred.notify.notified();
            let cleanup_result = {
                let inner = self.state.namespace.deferred.inner.lock();
                if inner.cleanup_pending.contains(&ino) {
                    None
                } else if let Some(error) = inner.cleanup_errors.get(&ino) {
                    Some(Err(Arc::clone(error)))
                } else {
                    Some(Ok(()))
                }
            };
            match cleanup_result {
                Some(Ok(())) => return Ok(()),
                Some(Err(error)) => {
                    return Err(VfsError::Other(format!(
                        "failed to clean abandoned deferred file inode {ino}: {error}"
                    )));
                }
                None => notified.await,
            }
        }
    }

    /// Wait until a pending deferred create of `ino` is committed.
    ///
    /// Returns once committed metadata knows the inode, even while later
    /// queued operations for it (such as attribute updates) remain pending.
    pub(super) async fn wait_for_deferred_namespace_create(&self, ino: Ino) -> VfsResult<()> {
        // Re-read committed metadata only after this inode's progress moved,
        // not on every settle of an unrelated inode.
        let mut checked = None;
        loop {
            let notified = self.state.namespace.deferred.notify.notified();
            let progress = {
                let inner = self.state.namespace.deferred.inner.lock();
                if let Some(error) = inner.errors.get(&ino) {
                    return Err(VfsError::Other(format!(
                        "deferred namespace metadata commit failed for inode {ino}: {error}"
                    )));
                }
                let Some(progress) = inner.pending_inode_progress(ino) else {
                    return Ok(());
                };
                progress
            };
            if checked != Some(progress) {
                if self.sync_meta().get_attr(ino).is_ok() {
                    return Ok(());
                }
                checked = Some(progress);
            }
            notified.await;
        }
    }

    /// Reject `name` when a deferred create for it is still pending.
    fn reject_pending_deferred_entry(&self, parent: Ino, name: &[u8]) -> VfsResult<()> {
        if self.deferred_namespace_lookup(parent, name).is_some() {
            return Err(VfsError::Meta(MetaError::EntryExists {
                parent,
                name: String::from_utf8_lossy(name).into_owned(),
            }));
        }
        Ok(())
    }

    pub(super) async fn wait_for_deferred_namespace_entry(
        &self,
        parent: Ino,
        name: &[u8],
    ) -> VfsResult<()> {
        if let Some(attr) = self.deferred_namespace_lookup(parent, name) {
            self.wait_for_deferred_namespace_metadata(attr.ino).await?;
        }
        Ok(())
    }

    fn has_pending_creates(&self) -> bool {
        let inner = self.state.namespace.deferred.inner.lock();
        !inner.entries.is_empty()
    }

    /// Return whether an acknowledged create under `dir` has not settled yet.
    ///
    /// Metadata emptiness checks cannot see such a child, so `dir` is not empty.
    fn has_deferred_namespace_children(&self, dir: Ino) -> bool {
        self.state
            .namespace
            .deferred
            .inner
            .lock()
            .parent_updates
            .contains_key(&dir)
    }

    /// Wait until no admitted create under `dir` is pending.
    async fn wait_for_deferred_namespace_children(&self, dir: Ino) {
        loop {
            let notified = self.state.namespace.deferred.notify.notified();
            if !self.has_deferred_namespace_children(dir) {
                return;
            }
            notified.await;
        }
    }

    /// Return whether deferred namespace metadata is currently pending for `ino`.
    ///
    /// This is a non-blocking snapshot and may change immediately after return.
    pub fn has_deferred_namespace_metadata(&self, ino: Ino) -> bool {
        self.state
            .namespace
            .deferred
            .inner
            .lock()
            .pending_inodes
            .contains_key(&ino)
    }

    /// Return whether `ino` has deferred attributes or a pending deferred inode.
    pub(super) fn has_deferred_namespace_attr_or_inode(&self, ino: Ino) -> bool {
        let deferred = self.state.namespace.deferred.inner.lock();
        deferred.attrs.contains_key(&ino) || deferred.pending_inodes.contains_key(&ino)
    }

    /// Return an error when deferred namespace metadata persistence is degraded.
    pub fn ensure_deferred_namespace_metadata_healthy(&self) -> VfsResult<()> {
        if !self.read_only_mount
            && self
                .state
                .namespace
                .deferred
                .degraded
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(VfsError::MetadataPersistenceDegraded);
        }
        Ok(())
    }

    pub(super) fn deferred_namespace_shutdown_error(&self) -> Option<VfsError> {
        if self
            .state
            .namespace
            .deferred
            .degraded
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Some(VfsError::MetadataPersistenceDegraded);
        }
        let inner = self.state.namespace.deferred.inner.lock();
        let draining = self
            .state
            .namespace
            .deferred
            .draining
            .load(std::sync::atomic::Ordering::Acquire);
        if self.shutdown_requested()
            && (draining || !inner.queue.is_empty() || inner.backlog_operations != 0)
        {
            return Some(VfsError::Other(
                "deferred namespace metadata drain did not complete".to_string(),
            ));
        }
        None
    }

    /// Schedules the background drain for namespace metadata admitted in memory.
    pub fn schedule_deferred_namespace_metadata_drain(
        self: &Arc<Self>,
        runtime: &tokio::runtime::Handle,
    ) {
        self.state
            .namespace
            .deferred
            .set_owner(Arc::downgrade(self));
        if self
            .state
            .namespace
            .deferred
            .draining
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        let vfs = Arc::clone(self);
        self.track_background_task(runtime.spawn(async move {
            vfs.drain_deferred_namespace_metadata(None).await;
        }));
    }

    fn deferred_namespace_barrier_waiting(&self) -> bool {
        self.state
            .namespace
            .deferred
            .barrier_waiters
            .load(Ordering::Acquire)
            != 0
    }

    pub(super) async fn drain_deferred_namespace_metadata_for_barrier(&self) -> VfsResult<()> {
        let _barrier_waiter =
            DeferredNamespaceBarrierWaiter::register(&self.state.namespace.deferred);
        let cutoff = self
            .state
            .namespace
            .deferred
            .inner
            .lock()
            .admitted_operations;
        #[cfg(test)]
        self.state
            .namespace
            .deferred
            .barrier_cutoff
            .store(cutoff, std::sync::atomic::Ordering::Release);
        if !self
            .state
            .namespace
            .deferred
            .draining
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            self.drain_deferred_namespace_metadata(Some(cutoff)).await;
        } else {
            loop {
                let notified = self.state.namespace.deferred.notify.notified();
                let (settled, take_over) = {
                    let inner = self.state.namespace.deferred.inner.lock();
                    if inner.settled_operations >= cutoff {
                        (true, false)
                    } else {
                        let draining = self
                            .state
                            .namespace
                            .deferred
                            .draining
                            .load(std::sync::atomic::Ordering::Acquire);
                        if !draining && !inner.queue.is_empty() {
                            (
                                false,
                                self.state
                                    .namespace
                                    .deferred
                                    .draining
                                    .compare_exchange(
                                        false,
                                        true,
                                        std::sync::atomic::Ordering::AcqRel,
                                        std::sync::atomic::Ordering::Acquire,
                                    )
                                    .is_ok(),
                            )
                        } else {
                            (false, false)
                        }
                    }
                };
                if settled {
                    break;
                }
                if take_over {
                    self.drain_deferred_namespace_metadata(Some(cutoff)).await;
                    break;
                }
                notified.await;
            }
        }
        if let Some(error) = self.deferred_namespace_shutdown_error() {
            return Err(error);
        }
        Ok(())
    }

    pub(super) async fn wait_for_deferred_namespace_metadata_during_shutdown(
        &self,
        timeout: Duration,
    ) -> VfsResult<()> {
        let cutoff = self
            .state
            .namespace
            .deferred
            .inner
            .lock()
            .admitted_operations;
        self.resume_deferred_namespace_metadata_drain();

        let sleep = tokio::time::sleep(timeout);
        tokio::pin!(sleep);
        loop {
            let notified = self.state.namespace.deferred.notify.notified();
            let (drained, cleanup_error) = {
                let inner = self.state.namespace.deferred.inner.lock();
                let cleanup_error = inner
                    .cleanup_errors
                    .iter()
                    .next()
                    .map(|(ino, error)| (*ino, Arc::clone(error)));
                let drained = inner.settled_operations >= cutoff
                    && inner.cleanup_pending.is_empty()
                    && !self
                        .state
                        .namespace
                        .deferred
                        .draining
                        .load(std::sync::atomic::Ordering::Acquire)
                    && inner.queue.is_empty()
                    && inner.backlog_operations == 0;
                (drained, cleanup_error)
            };
            if drained {
                if let Some((ino, error)) = cleanup_error {
                    return Err(VfsError::Other(format!(
                        "failed to clean abandoned deferred file inode {ino}: {error}"
                    )));
                }
                return self.deferred_namespace_shutdown_error().map_or(Ok(()), Err);
            }
            tokio::select! {
                _ = &mut sleep => {
                    return Err(VfsError::Other(
                        "deferred namespace metadata drain timed out during shutdown".to_string(),
                    ));
                }
                _ = notified => {}
            }
        }
    }

    fn resume_deferred_namespace_metadata_drain(&self) {
        let Some(vfs) = self.state.namespace.deferred.upgrade_owner() else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        vfs.schedule_deferred_namespace_metadata_drain(&runtime);
    }

    fn finish_deferred_namespace_drain(&self, resume_background_drain: bool) {
        self.state
            .namespace
            .deferred
            .draining
            .store(false, std::sync::atomic::Ordering::Release);
        if resume_background_drain && !self.state.namespace.deferred.inner.lock().queue.is_empty() {
            self.resume_deferred_namespace_metadata_drain();
        }
        self.state.namespace.deferred.notify.notify_waiters();
    }

    fn deferred_namespace_batch_linger_delay(&self) -> Duration {
        #[cfg(test)]
        {
            let override_ms = self
                .state
                .namespace
                .deferred
                .batch_linger_override_ms
                .load(Ordering::Acquire);
            if override_ms != 0 {
                return Duration::from_millis(override_ms);
            }
        }
        DEFERRED_NAMESPACE_BATCH_LINGER_DELAY
    }

    async fn drain_deferred_namespace_metadata(&self, cutoff: Option<u64>) {
        let mut batch = Vec::with_capacity(DEFERRED_NAMESPACE_BATCH_MAX_OPERATIONS);
        loop {
            if cutoff.is_some_and(|cutoff| {
                self.state
                    .namespace
                    .deferred
                    .inner
                    .lock()
                    .settled_operations
                    >= cutoff
            }) {
                self.finish_deferred_namespace_drain(true);
                break;
            }
            batch.clear();
            self.pop_deferred_namespace_batch(
                DEFERRED_NAMESPACE_BATCH_MAX_OPERATIONS,
                cutoff,
                &mut batch,
            );
            if batch.is_empty() {
                self.state
                    .namespace
                    .deferred
                    .draining
                    .store(false, std::sync::atomic::Ordering::Release);
                if self.state.namespace.deferred.inner.lock().queue.is_empty()
                    || self
                        .state
                        .namespace
                        .deferred
                        .draining
                        .swap(true, std::sync::atomic::Ordering::AcqRel)
                {
                    self.state.namespace.deferred.notify.notify_waiters();
                    break;
                }
                continue;
            }

            // Linger for more admissions only when nobody waits on this batch.
            // A barrier-owned drain commits up to its cutoff immediately, and a
            // barrier arriving mid-linger cuts the background linger short.
            let sleep = tokio::time::sleep(self.deferred_namespace_batch_linger_delay());
            tokio::pin!(sleep);
            while cutoff.is_none() && batch.len() < DEFERRED_NAMESPACE_BATCH_MAX_OPERATIONS {
                let notified = self.state.namespace.deferred.notify.notified();
                if self.deferred_namespace_barrier_waiting() {
                    break;
                }
                tokio::select! {
                    _ = notified => {
                        let room = DEFERRED_NAMESPACE_BATCH_MAX_OPERATIONS - batch.len();
                        self.pop_deferred_namespace_batch(room, cutoff, &mut batch);
                    }
                    _ = &mut sleep => break,
                }
            }

            let mut attempts = 0;
            let mut settle_after_batch = Vec::new();
            self.take_abandoned_deferred_namespace_ops(&mut batch, &mut settle_after_batch);
            while !batch.is_empty() {
                let result = self.commit_deferred_namespace_batch(&batch).await;
                match result {
                    Ok(committed_attrs) => {
                        for (op, committed_attr) in batch.iter().zip(committed_attrs) {
                            self.complete_deferred_namespace_op(op, &committed_attr);
                        }
                        break;
                    }
                    Err(error) => {
                        if let Some(failure) =
                            Self::failed_deferred_create(&error, &batch, attempts)
                        {
                            let conflict_index = failure.index;
                            if failure.degrade {
                                self.state
                                    .namespace
                                    .deferred
                                    .degraded
                                    .store(true, Ordering::Release);
                                attempts = 0;
                                error!(error = %error, "deferred create failed permanently; stopping new admissions");
                            }
                            let conflicting_operation = batch.remove(conflict_index);
                            let conflict_op = conflicting_operation.kind();
                            // Siblings under an invalid parent fail the same way;
                            // drop them now instead of one rolled-back commit each.
                            let invalid_parent = failure.invalid_parent;
                            let mut abandoned_inodes = HashSet::from([conflicting_operation.ino()]);
                            let mut abandoned_operations = vec![conflicting_operation];
                            for op in batch.split_off(conflict_index) {
                                if Self::deferred_namespace_op_depends_on(&op, &abandoned_inodes)
                                    || (invalid_parent.is_some()
                                        && op.created_parent() == invalid_parent)
                                {
                                    abandoned_inodes.insert(op.ino());
                                    abandoned_operations.push(op);
                                } else {
                                    batch.push(op);
                                }
                            }
                            let batch_abandoned = abandoned_operations.len();
                            let queued_abandoned = self.abandon_failed_deferred_namespace_batch(
                                abandoned_operations,
                                &error,
                                &mut settle_after_batch,
                            );
                            warn!(
                                error = %error,
                                conflict_index,
                                conflict_op,
                                abandoned_operations = batch_abandoned + queued_abandoned,
                                queued_abandoned_operations = queued_abandoned,
                                remaining_operations = batch.len(),
                                "deferred create failed; retrying independent operations"
                            );
                            continue;
                        }
                        if let Some(deleted_ino) =
                            Self::deleted_inode_setattr_target(&error, &batch)
                        {
                            let dropped_operations = Self::take_deleted_inode_deferred_setattrs(
                                &mut batch,
                                deleted_ino,
                                &mut settle_after_batch,
                            );
                            debug!(
                                ino = deleted_ino,
                                dropped_operations,
                                remaining_operations = batch.len(),
                                "dropped deferred setattr for an inode deleted before commit"
                            );
                            continue;
                        }
                        attempts += 1;
                        let batch_ops = batch
                            .iter()
                            .map(|op| (op.kind(), op.ino()))
                            .collect::<Vec<_>>();
                        if attempts >= DEFERRED_NAMESPACE_MAX_RETRIES {
                            self.state
                                .namespace
                                .deferred
                                .degraded
                                .store(true, std::sync::atomic::Ordering::Release);
                            let queued = std::mem::take(
                                &mut self.state.namespace.deferred.inner.lock().queue,
                            );
                            let failed_operations = batch.len() + queued.len();
                            batch.extend(queued);
                            self.abandon_failed_deferred_namespace_batch(
                                std::mem::take(&mut batch),
                                &error,
                                &mut settle_after_batch,
                            );
                            error!(
                                error = %error,
                                operations = failed_operations,
                                ?batch_ops,
                                "deferred namespace metadata batch commit failed permanently; abandoning batch"
                            );
                            break;
                        }
                        warn!(
                            attempt = attempts,
                            max_attempts = DEFERRED_NAMESPACE_MAX_RETRIES,
                            error = %error,
                            operations = batch.len(),
                            ?batch_ops,
                            "deferred namespace metadata batch commit failed; retrying"
                        );
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                }
            }
            // Settle drops and abandons only after the rest of their batch settled,
            // so the settled count never passes operations still awaiting commit.
            self.settle_deferred_namespace_ops_after_batch(&settle_after_batch);
        }
    }

    /// Name and missing-parent conflicts settle immediately. A non-directory
    /// parent still exhausts the retry budget and stops new admissions, but
    /// the failed create and its dependents can be isolated just as precisely.
    fn failed_deferred_create(
        error: &VfsError,
        batch: &[DeferredNamespaceOp],
        attempts: u8,
    ) -> Option<FailedDeferredCreate> {
        let VfsError::Meta(MetaError::NamespaceBatchOperation { index, source }) = error else {
            return None;
        };
        let parent = batch.get(*index)?.created_parent()?;
        let (invalid_parent, degrade) = match source.as_ref() {
            MetaError::EntryExists { .. } => (None, false),
            MetaError::InodeNotFound(ino) if parent == *ino => (Some(parent), false),
            MetaError::NotADirectory(ino)
                if parent == *ino && attempts + 1 >= DEFERRED_NAMESPACE_MAX_RETRIES =>
            {
                (Some(parent), true)
            }
            _ => return None,
        };
        Some(FailedDeferredCreate {
            index: *index,
            invalid_parent,
            degrade,
        })
    }

    /// Return the inode of a failed `SetAttr` whose own inode no longer exists.
    ///
    /// Attr-only setattr is admitted against an inode that exists locally, and a
    /// deferred create always precedes its dependent setattr in queue order. A
    /// missing target therefore means the inode was deleted (for example by
    /// unlink, rmdir, rename replacement, or a peer) after admission, so the
    /// update has nothing left to apply.
    fn deleted_inode_setattr_target(
        error: &VfsError,
        batch: &[DeferredNamespaceOp],
    ) -> Option<Ino> {
        let VfsError::Meta(MetaError::NamespaceBatchOperation { index, source }) = error else {
            return None;
        };
        let MetaError::InodeNotFound(missing) = source.as_ref() else {
            return None;
        };
        match batch.get(*index) {
            Some(DeferredNamespaceOp::SetAttr { attr, .. }) if attr.ino == *missing => {
                Some(*missing)
            }
            _ => None,
        }
    }

    /// Move every batched `SetAttr` for the deleted `ino` into `dropped` in one
    /// pass, so one deleted inode costs a single rolled-back commit attempt.
    ///
    /// The moved operations stay unsettled: a barrier compares the global
    /// settled count with its cutoff, so settling them before the remaining
    /// batch commits could release a barrier whose earlier operations are still
    /// in that batch.
    fn take_deleted_inode_deferred_setattrs(
        batch: &mut Vec<DeferredNamespaceOp>,
        ino: Ino,
        dropped: &mut Vec<DeferredNamespaceOp>,
    ) -> usize {
        let before = dropped.len();
        let (stale, live) = std::mem::take(batch).into_iter().partition(
            |op| matches!(op, DeferredNamespaceOp::SetAttr { attr, .. } if attr.ino == ino),
        );
        *batch = live;
        dropped.extend::<Vec<_>>(stale);
        dropped.len() - before
    }

    /// Settle operations dropped for a deleted inode or abandoned during their batch.
    fn settle_deferred_namespace_ops_after_batch(&self, ops: &[DeferredNamespaceOp]) {
        if ops.is_empty() {
            return;
        }
        {
            let mut inner = self.state.namespace.deferred.inner.lock();
            for op in ops {
                Self::settle_deferred_namespace_op_backlog(&mut inner, op);
            }
        }
        // Deleted-inode and abandon cleanup own the remaining runtime state for these inodes.
        self.invalidate_attr_read_cache(ops.iter().map(DeferredNamespaceOp::ino));
        self.state.namespace.deferred.notify.notify_waiters();
    }

    fn deferred_namespace_mutation(op: &DeferredNamespaceOp) -> NamespaceMutation {
        match op {
            DeferredNamespaceOp::CreateFile {
                attr,
                parent,
                name,
                uid,
                gid,
                mode,
            } => NamespaceMutation::CreateFile {
                ino: attr.ino,
                parent: *parent,
                name: name.clone(),
                uid: *uid,
                gid: *gid,
                mode: *mode,
            },
            DeferredNamespaceOp::CreateDir {
                attr,
                parent,
                name,
                uid,
                gid,
                mode,
            } => NamespaceMutation::CreateDir {
                ino: attr.ino,
                parent: *parent,
                name: name.clone(),
                uid: *uid,
                gid: *gid,
                mode: *mode,
            },
            DeferredNamespaceOp::SetAttr { attr, args } => NamespaceMutation::SetAttr {
                attr: attr.clone(),
                args: args.clone(),
            },
        }
    }

    async fn commit_deferred_namespace_batch(
        &self,
        ops: &[DeferredNamespaceOp],
    ) -> VfsResult<Vec<InodeAttr>> {
        let meta = self.meta.clone();
        let started = Instant::now();
        let mutations = ops
            .iter()
            .map(Self::deferred_namespace_mutation)
            .collect::<Vec<_>>();
        let stage_started = Instant::now();
        let result = crate::runtime::run_meta(meta, move |engine| {
            engine.apply_namespace_mutations(&mutations)
        })
        .await;
        let result = match result {
            Ok(committed_attrs) if committed_attrs.len() != ops.len() => {
                Err(VfsError::Other(format!(
                    "deferred namespace batch returned {} results for {} operations",
                    committed_attrs.len(),
                    ops.len()
                )))
            }
            result => result,
        };
        self.record_namespace_mutation_observability(stage_started.elapsed());
        if result.is_ok() {
            for op in ops {
                if matches!(
                    op,
                    DeferredNamespaceOp::CreateFile { .. } | DeferredNamespaceOp::CreateDir { .. }
                ) {
                    self.record_namespace_create_completed();
                }
            }
        }
        self.record_metadata_commit_observability(started.elapsed(), result.is_ok());
        result
    }

    fn retained_view_setattr_noop_allowed(args: &SetattrArgs) -> bool {
        args.size.is_none()
            && args.mode.is_none()
            && args.uid.is_none()
            && args.gid.is_none()
            && matches!(args.atime, TimeSpec::Omit)
            && matches!(args.mtime, TimeSpec::Omit)
            && matches!(args.crtime, TimeSpec::Omit)
    }

    fn setattr_attr_only_deferred_local(
        &self,
        ino: Ino,
        args: SetattrArgs,
    ) -> VfsResult<InodeAttr> {
        if self.is_runtime_stats_file_ino(ino) {
            return Err(Self::runtime_stats_access_denied_error());
        }
        self.enforce_access(ino, AccessLevel::ReadWrite)?;
        if self.is_synthesized_ignored_ino(ino) {
            let ignored = self.visible_ignored_entry_snapshot(ino)?;
            if ignored.view.is_some() {
                if (self.is_trash_container_ignored_ino(ino) && args.size.is_none())
                    || Self::retained_view_setattr_noop_allowed(&args)
                {
                    return Ok(ignored.attr);
                }
                return Err(VfsError::OperationNotSupported);
            }
            return self
                .update_ignored_entry(ino, |attr| {
                    if args.apply_attr_only(attr) {
                        attr.touch_ctime();
                    }
                })
                .ok_or(VfsError::Meta(MetaError::InodeNotFound(ino)));
        }
        if self.is_trash_container_ino(ino)? {
            if args.size.is_none() {
                return Ok(self.normalize_trash_root_attr(self.attr_only_setattr_base_attr(ino)?));
            }
            return Err(VfsError::OperationNotSupported);
        }

        let mut attr = self.attr_only_setattr_base_attr(ino)?;
        if args.apply_attr_only(&mut attr) {
            attr.touch_ctime();
        }

        Ok(attr)
    }

    fn attr_only_setattr_base_attr(&self, ino: Ino) -> VfsResult<InodeAttr> {
        if let Some(attr) = self.state.namespace.dirty_attrs.lock().get(&ino).cloned() {
            return Ok(attr);
        }
        let attr = self.getattr_base_unchecked(ino)?;
        self.enforce_access(ino, AccessLevel::ReadOnly)?;
        Ok(attr)
    }

    /// Apply attr-only metadata updates locally and commit them from the deferred metadata worker.
    pub fn setattr_attr_only_deferred_metadata(
        self: &Arc<Self>,
        ino: Ino,
        args: SetattrArgs,
        runtime: &tokio::runtime::Handle,
    ) -> VfsResult<InodeAttr> {
        if args.size.is_some() {
            return self.setattr_with_handle(None, ino, args);
        }
        let _timer = VfsForegroundWriteTimer::new(self, VfsForegroundWriteOp::Setattr);
        let operation = self.try_mutating_operation_admission()?;
        self.ensure_deferred_namespace_admission(std::mem::size_of::<DeferredNamespaceOp>())?;
        let cleanup = self.file_session_cleanup(ino);
        let permit = self.run_sync_future_with_admission(&operation, async {
            Ok(self
                .state
                .file_session
                .enter_op(ino, FileSessionOperation::Write)
                .await)
        })?;
        let _cleanup = cleanup.with_permit(permit);
        let attr = self.setattr_attr_only_deferred_local(ino, args.clone())?;
        // Synthesized entries and trash containers were answered locally; queuing
        // their projected attr would commit it to a missing or real inode row.
        if self.is_synthesized_ignored_ino(ino) || self.is_trash_container_ino(ino)? {
            return Ok(attr);
        }
        if self.is_scratch_inode(ino)? {
            return self.commit_scratch_attr_only_setattr(ino, attr, &args);
        }
        self.enqueue_deferred_namespace_op(
            None,
            attr.clone(),
            DeferredNamespaceOp::SetAttr {
                attr: attr.clone(),
                args,
            },
        )?;
        self.invalidate_attr_read_cache([ino]);
        self.schedule_deferred_namespace_metadata_drain(runtime);
        Ok(self.with_deferred_parent_updates(self.peek_dirty_attr(ino).unwrap_or(attr)))
    }

    /// Update inode attributes, optionally while holding an open handle.
    ///
    /// `fh` is used to enforce mutating handle access for size-changing updates.
    /// Other metadata updates mutate VFS and metadata-layer state in place while
    /// updating ctime and dirty attribute caches.
    pub fn setattr_with_handle(
        &self,
        fh: Option<u64>,
        ino: Ino,
        args: SetattrArgs,
    ) -> VfsResult<InodeAttr> {
        self.setattr_with_handle_and_mtime(fh, ino, args, false)
    }

    /// Apply POSIX size-change modification timestamps while preserving explicit mtime.
    pub fn setattr_with_handle_posix(
        &self,
        fh: Option<u64>,
        ino: Ino,
        args: SetattrArgs,
    ) -> VfsResult<InodeAttr> {
        self.setattr_with_handle_and_mtime(fh, ino, args, true)
    }

    fn setattr_with_handle_and_mtime(
        &self,
        fh: Option<u64>,
        ino: Ino,
        args: SetattrArgs,
        update_mtime: bool,
    ) -> VfsResult<InodeAttr> {
        let _timer = VfsForegroundWriteTimer::new(self, VfsForegroundWriteOp::Setattr);
        let operation = self.try_mutating_operation_admission()?;
        if self.is_runtime_stats_file_ino(ino) {
            return Err(Self::runtime_stats_access_denied_error());
        }
        self.enforce_access(ino, AccessLevel::ReadWrite)?;
        if self.is_synthesized_ignored_ino(ino) {
            let ignored = self.visible_ignored_entry_snapshot(ino)?;
            if ignored.view.is_some() {
                if (self.is_trash_container_ignored_ino(ino) && args.size.is_none())
                    || Self::retained_view_setattr_noop_allowed(&args)
                {
                    return Ok(ignored.attr);
                }
                return Err(VfsError::OperationNotSupported);
            }
            return self
                .update_ignored_entry(ino, |attr| {
                    if let Some(new_size) = args.size {
                        if update_mtime
                            && new_size != attr.size
                            && matches!(args.mtime, TimeSpec::Omit)
                        {
                            attr.touch_mtime();
                        }
                        attr.size = new_size;
                        attr.committed_size = new_size;
                    }
                    if let Some(mode) = args.mode {
                        attr.mode = mode & 0o7777;
                    }
                    if let Some(uid) = args.uid {
                        attr.uid = uid;
                    }
                    if let Some(gid) = args.gid {
                        attr.gid = gid;
                    }
                    if let Some(ns) = args.atime.resolve() {
                        attr.atime = ns;
                    }
                    if let Some(ns) = args.mtime.resolve() {
                        attr.mtime = ns;
                    }
                    if let Some(ns) = args.crtime.resolve() {
                        attr.crtime = ns;
                    }
                    if let Some(wa) = args.win_attrs {
                        attr.win_attrs = wa;
                    }
                    attr.touch_ctime();
                })
                .ok_or(VfsError::Meta(MetaError::InodeNotFound(ino)));
        }
        if self.is_trash_container_ino(ino)? {
            if args.size.is_none() {
                return Ok(self.normalize_trash_root_attr(self.attr_only_setattr_base_attr(ino)?));
            }
            return Err(VfsError::OperationNotSupported);
        }
        if self.is_scratch_inode(ino)? {
            if args.size.is_some() {
                if let Some(handle) = fh {
                    self.enforce_mutating_handle_access(handle, ino)?;
                }
                return self.run_sync_future_with_admission(
                    &operation,
                    self.setattr_scratch_with_size_change(ino, args, update_mtime),
                );
            }
            let cleanup = self.file_session_cleanup(ino);
            let permit = self.run_sync_future_with_admission(&operation, async {
                Ok(self
                    .state
                    .file_session
                    .enter_op(ino, FileSessionOperation::Write)
                    .await)
            })?;
            let _cleanup = cleanup.with_permit(permit);
            let attr = self.attr_only_setattr_base_attr(ino)?;
            return self.commit_scratch_attr_only_setattr(ino, attr, &args);
        }

        let attr = self.attr_only_setattr_base_attr(ino)?;
        // Handle-backed growth stays local (create, SetEndOfFile, write); other updates
        // must not race a pending create commit.
        let defers_handle_growth = args.size.is_some_and(|new_size| {
            handle_backed_growth_may_defer_strict_flush(fh, new_size, attr.size, &args)
        });
        if !defers_handle_growth && self.has_deferred_namespace_metadata(ino) {
            self.run_sync_future_with_admission(
                &operation,
                self.drain_deferred_namespace_metadata_for_barrier(),
            )?;
        }
        if let Some(new_size) = args.size {
            if let Some(handle) = fh {
                self.enforce_mutating_handle_access(handle, ino)?;
            } else {
                self.enforce_no_known_foreign_hard_lock(ino)?;
            }
            // Writers are excluded while the Write session is held, so an
            // unchanged size here is a real no-op that needs no strict flush.
            let cleanup = self.file_session_cleanup(ino);
            let permit = self.run_sync_future_with_admission(&operation, async {
                Ok(self
                    .state
                    .file_session
                    .enter_op(ino, FileSessionOperation::Write)
                    .await)
            })?;
            let cleanup = cleanup.with_permit(permit);
            let attr = self.attr_only_setattr_base_attr(ino)?;
            if new_size == attr.size {
                return self.commit_attr_only_setattr(ino, attr, &args);
            }
            drop(cleanup);
            let defer_handle_growth_flush =
                handle_backed_growth_may_defer_strict_flush(fh, new_size, attr.size, &args);
            let updated = self.run_sync_future_with_admission(
                &operation,
                self.setattr_with_size_change(ino, args, defer_handle_growth_flush, update_mtime),
            )?;
            return Ok(updated);
        }

        let cleanup = self.file_session_cleanup(ino);
        let permit = self.run_sync_future_with_admission(&operation, async {
            Ok(self
                .state
                .file_session
                .enter_op(ino, FileSessionOperation::Write)
                .await)
        })?;
        let _cleanup = cleanup.with_permit(permit);
        let attr = self.attr_only_setattr_base_attr(ino)?;
        self.commit_attr_only_setattr(ino, attr, &args)
    }

    /// Applies non-size attributes to a scratch inode; caller holds its Write session.
    fn commit_scratch_attr_only_setattr(
        &self,
        ino: Ino,
        mut attr: InodeAttr,
        args: &SetattrArgs,
    ) -> VfsResult<InodeAttr> {
        let mut committed = self.sync_meta().get_scratch_attr(ino)?;
        if args.apply_attr_only(&mut committed) {
            committed.touch_ctime();
            self.sync_meta().set_scratch_attr(&committed)?;
            if let Some(dirty) = self.state.namespace.dirty_attrs.lock().get_mut(&ino) {
                args.apply_attr_only(dirty);
                dirty.ctime = committed.ctime;
                attr = dirty.clone();
            } else {
                attr = committed;
            }
            self.invalidate_attr_read_cache([ino]);
        }
        Ok(attr)
    }

    async fn setattr_scratch_with_size_change(
        &self,
        ino: Ino,
        args: SetattrArgs,
        update_mtime: bool,
    ) -> VfsResult<InodeAttr> {
        self.wait_for_deferred_materialization_inflight(ino).await;
        let session = self
            .state
            .file_session
            .enter_op(ino, FileSessionOperation::Flush)
            .await;
        let result: VfsResult<InodeAttr> = async {
            let _ = self.materialize_writer_stack_for_inode(ino).await?;
            self.flush_local_dirty_state(ino, LocalSyncPolicy::Strict)
                .await?;
            let mut attr = self.sync_meta().get_scratch_attr(ino)?;
            if attr.kind == FileType::Directory {
                return Err(VfsError::Meta(MetaError::IsADirectory(ino)));
            }
            let new_size = args.size.unwrap_or(attr.size);
            let old_size = attr.size;
            let _ = args.apply_attr_only(&mut attr);
            if new_size != old_size && update_mtime && matches!(args.mtime, TimeSpec::Omit) {
                attr.touch_mtime();
            }
            attr.touch_ctime();
            if new_size != old_size {
                self.state.writer_stack.clear_inode(ino);
                attr.size = new_size;
                let displaced = self.sync_meta().truncate_scratch(ino, new_size, &attr)?;
                if !displaced.is_empty()
                    && let Err(error) = self.payload_store_remove_batch_async(&displaced).await
                {
                    warn!(ino, %error, "failed to remove displaced scratch truncate payloads");
                }
            } else {
                self.sync_meta().set_scratch_attr(&attr)?;
            }
            self.state.namespace.dirty_attrs.lock().remove(&ino);
            self.invalidate_attr_read_cache([ino]);
            Ok(attr)
        }
        .await;
        drop(session);
        self.state.file_session.gc_if_idle(ino);
        result
    }

    /// Applies non-size attributes; the caller holds the inode's Write session.
    fn commit_attr_only_setattr(
        &self,
        ino: Ino,
        mut attr: InodeAttr,
        args: &SetattrArgs,
    ) -> VfsResult<InodeAttr> {
        if args.apply_attr_only(&mut attr) {
            attr.touch_ctime();
            self.state
                .namespace
                .dirty_attrs
                .lock()
                .insert(ino, attr.clone());
            self.sync_meta().set_attr(&attr)?;
            self.invalidate_attr_read_cache([ino]);
            self.clear_matching_dirty_attr_if_committed(ino, &attr);
            self.refresh_inode_incarnation_state_from_attr(ino, &attr);
        }

        Ok(self.with_deferred_parent_updates(attr))
    }

    async fn setattr_with_size_change(
        &self,
        ino: Ino,
        args: SetattrArgs,
        defer_handle_growth_flush: bool,
        update_mtime: bool,
    ) -> VfsResult<InodeAttr> {
        // A lingering deferred materialization task holds the materialize gate.
        // Like flush and fsync, a strict size change interrupts and waits for
        // it. Deferred handle growth may overtake materialization, so it only
        // asks the task to stop lingering while it waits for the gate.
        let materialize_interrupt = if defer_handle_growth_flush {
            self.state
                .deferred_materialize_inflight
                .request_interrupt(ino)
        } else {
            self.wait_for_deferred_materialization_inflight(ino).await;
            None
        };
        let session = self
            .state
            .file_session
            .enter_op(ino, FileSessionOperation::Flush)
            .await;
        drop(materialize_interrupt);
        let result: VfsResult<InodeAttr> = async {
            let candidate_old_attr = if defer_handle_growth_flush {
                Some(self.getattr_async(ino).await?)
            } else {
                None
            };
            let has_active_dirty_writer =
                candidate_old_attr.is_some() && self.state.writer_stack.has_dirty_writers(ino);
            let defer_strict_flush_for_growth =
                candidate_old_attr.as_ref().is_some_and(|old_attr| {
                    args.size.is_some_and(|new_size| new_size > old_attr.size)
                        && (has_active_dirty_writer
                            || (!Self::needs_epoch_finalization(old_attr)
                                && !self.inode_has_materialized_publish_work(
                                    ino,
                                    old_attr.content_epoch,
                                )
                                && !self.inode_has_unmaterialized_overlay_for_finalize(ino)))
                });
            let old_attr = if defer_strict_flush_for_growth {
                candidate_old_attr.expect("candidate attr present for deferred growth")
            } else {
                let persisted_slice_bytes_before_flush =
                    self.total_pending_persisted_local_dirty_slice_bytes();
                let materialized_writer_stack_bytes =
                    self.materialize_writer_stack_for_inode(ino).await?;
                self.flush_local_dirty_state(ino, LocalSyncPolicy::Strict)
                    .await?;
                self.maybe_payload_store_sync_data_async(
                    materialized_writer_stack_bytes
                        .saturating_add(persisted_slice_bytes_before_flush)
                        as u64,
                    LocalSyncPolicy::Strict,
                )
                .await?;

                self.getattr_async(ino).await?
            };
            let _quota = self.reserve_logical_growth(
                ino,
                old_attr.size,
                args.size.unwrap_or(old_attr.size),
            )?;
            let defer_growth_for_active_dirty_writer =
                defer_strict_flush_for_growth && has_active_dirty_writer;
            let mut attr = old_attr.clone();
            let mut truncate_mutation = None;
            let mut requeue_retained_uploads = false;

            if let Some(new_size) = args.size
                && new_size != attr.size
            {
                if update_mtime && matches!(args.mtime, TimeSpec::Omit) {
                    attr.touch_mtime();
                }
                if new_size < attr.size {
                    self.state.writer_stack.clear_inode(ino);
                    self.begin_size_change_incarnation(ino, &mut attr);
                    truncate_mutation = Some(self.truncate_blocks(
                        ino,
                        new_size,
                        attr.size,
                        old_attr.content_epoch,
                    )?);
                    requeue_retained_uploads = true;
                } else {
                    let has_publish_work_for_current_epoch = Self::needs_epoch_finalization(&attr)
                        || self.inode_has_materialized_publish_work(ino, attr.content_epoch);
                    // Active dirty writers keep the current epoch open, so size-only
                    // handle-backed growth can merge into that pending incarnation
                    // instead of forcing strict syncs and upload requeues.
                    if has_publish_work_for_current_epoch && !defer_growth_for_active_dirty_writer {
                        self.begin_size_change_incarnation(ino, &mut attr);
                        requeue_retained_uploads = true;
                    } else {
                        self.begin_pending_incarnation(ino, &mut attr);
                    }
                }
                attr.size = new_size;
                self.update_pending_incarnation_size(ino, attr.size);
            }

            if let Some(mode) = args.mode {
                attr.mode = mode & 0o7777;
            }

            if let Some(uid) = args.uid {
                attr.uid = uid;
            }

            if let Some(gid) = args.gid {
                attr.gid = gid;
            }

            if let Some(ns) = args.atime.resolve() {
                attr.atime = ns;
            }

            if let Some(ns) = args.mtime.resolve() {
                attr.mtime = ns;
            }

            if let Some(ns) = args.crtime.resolve() {
                attr.crtime = ns;
            }

            if let Some(wa) = args.win_attrs {
                attr.win_attrs = wa;
            }

            attr.touch_ctime();
            self.state
                .namespace
                .dirty_attrs
                .lock()
                .insert(ino, attr.clone());
            self.invalidate_attr_read_cache([ino]);

            if !defer_strict_flush_for_growth {
                let flush_result = match self.fail_size_change_setattr_before_flush_for_test() {
                    Ok(()) => {
                        self.flush_local_dirty_state(ino, LocalSyncPolicy::Strict)
                            .await
                    }
                    Err(error) => Err(error),
                };
                if let Err(error) = flush_result {
                    self.rollback_failed_size_change_setattr(
                        ino,
                        &old_attr,
                        truncate_mutation.as_ref(),
                    )?;
                    return Err(error);
                }
                if truncate_mutation.is_some() {
                    self.clear_matching_dirty_attr_if_committed(ino, &attr);
                }
            }

            if requeue_retained_uploads {
                self.requeue_retained_overlay_uploads_for_size_change(
                    ino,
                    attr.size,
                    attr.content_epoch,
                );
                if attr.size > old_attr.size {
                    self.preserve_resolved_regular_file_graph_for_size_change(ino, attr.size)?;
                }
            }
            self.finalize_truncate_cleanup(ino, truncate_mutation.as_ref());
            self.refresh_inode_incarnation_state_from_attr(ino, &attr);
            Ok(attr)
        }
        .await;
        if let Ok(attr) = &result {
            // Size changes advance the inode incarnation. Keep every open
            // handle's fallback snapshot in step before releasing the Flush
            // session, so a later writeback through a sibling handle cannot
            // reintroduce its pre-truncate EOF or content epoch.
            self.handle_table.update_open_attrs_for_inode(ino, attr);
        }
        drop(session);
        self.state.file_session.gc_if_idle(ino);
        result
    }

    fn inode_has_materialized_publish_work(&self, ino: Ino, content_epoch: u64) -> bool {
        self.pending_uploads_for_inode(ino)
            .iter()
            .any(|(_, _, pending_epoch)| *pending_epoch == content_epoch)
            || self
                .sync_meta()
                .has_local_regular_file_overlay(ino)
                .unwrap_or_else(|error| {
                    warn!(
                        ino,
                        error = %error,
                        "failed to inspect local regular-file overlay before size growth"
                    );
                    true
                })
            || self
                .state
                .upload
                .pending_epoch_finalizations
                .lock()
                .iter()
                .any(|pending| pending.0 == ino && pending.1 == content_epoch)
    }

    fn rollback_failed_size_change_setattr(
        &self,
        ino: Ino,
        old_attr: &InodeAttr,
        truncate_mutation: Option<&TruncateMutation>,
    ) -> VfsResult<()> {
        self.clear_pending_payloads_for_inode(ino);
        self.state.namespace.dirty_attrs.lock().remove(&ino);
        self.invalidate_attr_read_cache([ino]);

        self.rollback_truncate_mutation(ino, old_attr.content_epoch, truncate_mutation)?;

        self.sync_meta().set_attr(old_attr)?;
        self.refresh_inode_incarnation_state_from_attr(ino, old_attr);
        Ok(())
    }

    fn rollback_truncate_mutation(
        &self,
        ino: Ino,
        restore_content_epoch: u64,
        truncate_mutation: Option<&TruncateMutation>,
    ) -> VfsResult<()> {
        let Some(mutation) = truncate_mutation else {
            return Ok(());
        };

        if let Some(block_index) = mutation.installed_pending_tail_block {
            self.clear_pending_payload(ino, block_index);
        }

        if !mutation.restore_slices.is_empty() {
            self.sync_meta()
                .flush_regular_file_overlay_slices_with_attr(ino, &mutation.restore_slices, None)?;
        }

        let mut live_extents = Vec::new();
        for (chunk_id, slices) in &mutation.restore_slices {
            let chunk_base = chunk_start_offset(*chunk_id, DEFAULT_CHUNK_SIZE);
            for slice in slices {
                let Some(block) = slice.payload.as_ref() else {
                    continue;
                };
                let absolute_offset = chunk_base.saturating_add(slice.range.start as u64);
                let block_index = block_index_from_offset(absolute_offset, self.block_size);
                live_extents.push((ino, block_index, block.object_id, restore_content_epoch));
            }
        }
        if !live_extents.is_empty() {
            self.record_live_extents(&live_extents);
        }

        Ok(())
    }

    fn finalize_truncate_cleanup(&self, ino: Ino, truncate_mutation: Option<&TruncateMutation>) {
        let Some(mutation) = truncate_mutation else {
            return;
        };

        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::SystemTime::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        let mut scheduled_for_gc = std::collections::HashSet::new();
        for (block_index, object_id) in &mutation.removed_objects {
            if scheduled_for_gc.insert(*object_id)
                && let Err(error) = self.sync_meta().add_pending_deletion(*object_id, timestamp)
            {
                warn!(
                    ino,
                    object_id = *object_id,
                    error = %error,
                    "failed to schedule truncated object for deferred deletion"
                );
            }
            self.evict_block_from_caches(ino, *block_index, *object_id);
        }
    }

    fn requeue_retained_overlay_uploads_for_size_change(
        &self,
        ino: Ino,
        size: u64,
        content_epoch: u64,
    ) {
        let mut retained =
            std::collections::BTreeMap::<u64, (super::overlay::ObjectUploadGeometry, u32)>::new();
        if size > 0 {
            match self
                .sync_meta()
                .lookup_regular_file_stored_slices(ino, 0, size)
            {
                Ok(spans) => {
                    for span in spans {
                        if span.source != ResolvedSliceSource::Overlay {
                            continue;
                        }
                        let Some(payload) = span.payload else {
                            continue;
                        };
                        let chunk_base = chunk_start_offset(span.chunk_id, DEFAULT_CHUNK_SIZE);
                        let absolute_offset =
                            chunk_base.saturating_add(u64::from(span.range.start));
                        let geometry = super::overlay::ObjectUploadGeometry::new(
                            absolute_offset,
                            payload.offset,
                            payload.length,
                        );
                        retained
                            .entry(payload.object_id)
                            .and_modify(|(current, block_index)| {
                                if absolute_offset < current.offset {
                                    *block_index =
                                        block_index_from_offset(absolute_offset, self.block_size);
                                }
                                current.include(geometry);
                            })
                            .or_insert((
                                geometry,
                                block_index_from_offset(absolute_offset, self.block_size),
                            ));
                    }
                }
                Err(error) => {
                    warn!(
                        ino,
                        error = %error,
                        "failed to inspect retained overlay payloads after size change"
                    );
                    return;
                }
            }
        }

        if retained.is_empty() {
            self.cancel_pending_uploads_for_inode(ino);
            return;
        }

        let object_ids: Vec<_> = retained.keys().copied().collect();
        if let Err(error) = self.cached_store.link_upload_stage_batch(&object_ids) {
            warn!(
                ino,
                object_count = object_ids.len(),
                error = %error,
                "failed to relink retained overlay payloads after size change"
            );
        }

        let upload_ops: Vec<_> = retained
            .iter()
            .map(|(object_id, (geometry, _))| {
                let payload_len = self
                    .local_payload_backend
                    .object_stats(*object_id)
                    .map(|stats| stats.payload_len);
                (
                    ino,
                    geometry.offset,
                    geometry.file_mapping(),
                    *object_id,
                    content_epoch,
                    payload_len.unwrap_or(geometry.payload_len),
                )
            })
            .collect();
        let mut retained_pending = std::collections::HashMap::new();
        let mut cancel_pending = Vec::new();
        for op in self.pending_uploads_snapshot_for_inode(ino) {
            if retained.contains_key(&op.object_id) {
                retained_pending.insert(op.object_id, op);
            } else {
                cancel_pending.push(op);
            }
        }
        if !retained_pending.is_empty() {
            self.cancel_upload_token_for_inode(ino);
        }
        let mut submit_upload_ops = Vec::new();
        for op in upload_ops {
            let (op_ino, offset, file_mapping, object_id, op_epoch, payload_len) = op;
            if let Some(current) = retained_pending.remove(&object_id) {
                let mut rebased = current.clone();
                rebased.offset = offset;
                rebased.file_mapping = file_mapping;
                rebased.content_epoch = op_epoch;
                rebased.payload_len = payload_len;
                if self.cached_store.requeue_rebased_upload(&current, rebased) {
                    continue;
                }
            }
            submit_upload_ops.push((
                op_ino,
                offset,
                file_mapping,
                object_id,
                op_epoch,
                payload_len,
            ));
        }
        for op in cancel_pending {
            self.cached_store.cancel_upload(&op);
        }
        let live_extents: Vec<_> = retained
            .into_iter()
            .map(|(object_id, (_, block_index))| (ino, block_index, object_id, content_epoch))
            .collect();
        self.record_live_extents(&live_extents);
        self.cached_store.submit_uploads_batch(&submit_upload_ops);
        self.state.file_session.note_background_transition(
            ino,
            FileSessionOperation::Upload,
            "queued",
        );
    }

    fn preserve_resolved_regular_file_graph_for_size_change(
        &self,
        ino: Ino,
        size: u64,
    ) -> VfsResult<()> {
        if size == 0 {
            return Ok(());
        }

        let mut chunks = std::collections::BTreeMap::<ChunkId, Vec<SliceRecord>>::new();
        for span in self
            .sync_meta()
            .lookup_regular_file_stored_slices(ino, 0, size)?
        {
            match span.source {
                ResolvedSliceSource::Base | ResolvedSliceSource::Hole => {}
                ResolvedSliceSource::Overlay => {
                    let Some(payload) = span.payload else {
                        continue;
                    };
                    let mut slice =
                        SliceRecord::new(SliceId(0), SliceOrder(0), span.range, payload);
                    slice.payload_state = PayloadRefState::Uploaded;
                    chunks.entry(span.chunk_id).or_default().push(slice);
                }
                ResolvedSliceSource::OverlayTombstone | ResolvedSliceSource::BaseTombstone => {
                    chunks
                        .entry(span.chunk_id)
                        .or_default()
                        .push(SliceRecord::tombstone(
                            SliceId(0),
                            SliceOrder(0),
                            span.range,
                        ));
                }
            }
        }

        if chunks.is_empty() {
            return Ok(());
        }

        self.sync_meta()
            .flush_regular_file_overlay_slices_with_attr(
                ino,
                &chunks.into_iter().collect::<Vec<_>>(),
                None,
            )?;
        Ok(())
    }

    fn truncate_tombstone_slices(
        &self,
        start_offset: u64,
        chunk_ids: &[ChunkId],
    ) -> VfsResult<ChunkSliceBatch> {
        let mut chunks = std::collections::BTreeMap::<ChunkId, Vec<SliceRecord>>::new();
        for &chunk_id in chunk_ids {
            let chunk_start = chunk_start_offset(chunk_id, DEFAULT_CHUNK_SIZE);
            let start = start_offset.saturating_sub(chunk_start);
            if start >= u64::from(DEFAULT_CHUNK_SIZE) {
                continue;
            }
            let range = SliceRange::new(start as u32, DEFAULT_CHUNK_SIZE)
                .ok_or_else(|| VfsError::Other("invalid truncate tombstone range".to_string()))?;
            chunks
                .entry(chunk_id)
                .or_default()
                .push(SliceRecord::tombstone(SliceId(0), SliceOrder(0), range));
        }
        Ok(chunks.into_iter().collect())
    }

    fn truncate_restore_slices_and_removed_objects(
        &self,
        ino: Ino,
        new_size: u64,
        chunk_ids: &[ChunkId],
    ) -> VfsResult<(ChunkSliceBatch, RemovedObjectList)> {
        let mut kept_object_ids = std::collections::HashSet::new();
        if new_size > 0 {
            for span in self
                .sync_meta()
                .lookup_regular_file_stored_slices(ino, 0, new_size)?
            {
                if let Some(block) = span.payload {
                    kept_object_ids.insert(block.object_id);
                }
            }
        }

        let mut restore_chunks = std::collections::BTreeMap::<ChunkId, Vec<SliceRecord>>::new();
        let mut removed_objects = Vec::new();
        let mut removed_seen = std::collections::HashSet::new();
        for &chunk_id in chunk_ids {
            let chunk_start = chunk_start_offset(chunk_id, DEFAULT_CHUNK_SIZE);
            let start = new_size.max(chunk_start);
            let end = chunk_start.saturating_add(u64::from(DEFAULT_CHUNK_SIZE));
            if start >= end {
                continue;
            }
            for span in self
                .sync_meta()
                .lookup_regular_file_slices(ino, start, end - start)?
            {
                let chunk_base = chunk_start_offset(span.chunk_id, DEFAULT_CHUNK_SIZE);
                let absolute_offset = chunk_base.saturating_add(span.range.start as u64);
                let block_index = block_index_from_offset(absolute_offset, self.block_size);
                match span.payload {
                    Some(block) => {
                        if matches!(span.source, ResolvedSliceSource::Overlay)
                            && !kept_object_ids.contains(&block.object_id)
                            && removed_seen.insert(block.object_id)
                        {
                            removed_objects.push((block_index, block.object_id));
                        }
                        let mut slice =
                            SliceRecord::new(SliceId(0), SliceOrder(0), span.range, block);
                        slice.payload_state = match span.source {
                            ResolvedSliceSource::Base => PayloadRefState::Published,
                            _ => PayloadRefState::LocalOnly,
                        };
                        restore_chunks.entry(span.chunk_id).or_default().push(slice);
                    }
                    None if matches!(
                        span.source,
                        ResolvedSliceSource::OverlayTombstone | ResolvedSliceSource::BaseTombstone
                    ) =>
                    {
                        restore_chunks.entry(span.chunk_id).or_default().push(
                            SliceRecord::tombstone(SliceId(0), SliceOrder(0), span.range),
                        );
                    }
                    None => {}
                }
            }
        }

        Ok((restore_chunks.into_iter().collect(), removed_objects))
    }

    fn truncate_blocks(
        &self,
        ino: Ino,
        new_size: u64,
        old_size: u64,
        restore_content_epoch: u64,
    ) -> VfsResult<TruncateMutation> {
        let first_block_to_remove = if new_size == 0 {
            0
        } else {
            block_index_from_offset(new_size - 1, self.block_size) + 1
        };
        // The stored graph can extend past visible EOF; mask its entire suffix before GC.
        let chunk_ids = self.sync_meta().get_regular_file_chunk_ids(ino)?;
        let (restore_slices, removed_objects) =
            self.truncate_restore_slices_and_removed_objects(ino, new_size, &chunk_ids)?;
        let mutation = TruncateMutation {
            removed_objects,
            restore_slices,
            installed_pending_tail_block: None,
        };

        let tombstones = self.truncate_tombstone_slices(new_size, &chunk_ids)?;
        if let Err(error) = self
            .sync_meta()
            .flush_regular_file_overlay_slices_with_attr(ino, &tombstones, None)
        {
            return Err(error.into());
        }

        let mut removed_block_count = 0usize;
        for object_idx in
            first_block_to_remove..=block_index_from_offset(old_size - 1, self.block_size)
        {
            self.clear_pending_payload(ino, object_idx);
            self.remove_live_extent(ino, object_idx);
            removed_block_count = removed_block_count.saturating_add(1);
            if let Err(error) = self
                .fail_size_change_truncate_after_first_removed_block_for_test(removed_block_count)
            {
                self.rollback_truncate_mutation(ino, restore_content_epoch, Some(&mutation))?;
                return Err(error);
            }
        }

        if new_size > 0 {
            let new_last_block = block_index_from_offset(new_size - 1, self.block_size);
            let last_block_offset = offset_within_block(new_size - 1, self.block_size);
            let new_last_len = last_block_offset as usize + 1;
            self.remove_live_extent(ino, new_last_block);
            let trimmed_local =
                match self.trim_local_payload_staging(ino, new_last_block, new_last_len) {
                    Ok(trimmed_local) => trimmed_local,
                    Err(error) => {
                        self.rollback_truncate_mutation(
                            ino,
                            restore_content_epoch,
                            Some(&mutation),
                        )?;
                        return Err(error);
                    }
                };
            if !trimmed_local {
                let _ = new_last_block;
                let _ = new_last_len;
            }
        }

        Ok(mutation)
    }

    #[cfg(test)]
    pub(super) fn arm_fail_next_size_change_setattr_before_flush_for_test(&self) {
        self.fail_next_size_change_setattr_before_flush
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    fn fail_size_change_setattr_before_flush_for_test(&self) -> VfsResult<()> {
        if self
            .fail_next_size_change_setattr_before_flush
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            Err(VfsError::Other(
                "simulated size-changing setattr local persist failure".to_string(),
            ))
        } else {
            Ok(())
        }
    }

    #[cfg(not(test))]
    fn fail_size_change_setattr_before_flush_for_test(&self) -> VfsResult<()> {
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn arm_fail_next_size_change_truncate_after_first_removed_block_for_test(&self) {
        self.fail_next_size_change_truncate_after_first_removed_block
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    fn fail_size_change_truncate_after_first_removed_block_for_test(
        &self,
        removed_block_count: usize,
    ) -> VfsResult<()> {
        if removed_block_count == 1
            && self
                .fail_next_size_change_truncate_after_first_removed_block
                .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            Err(VfsError::Other(
                "simulated truncate mutation failure after first removed block".to_string(),
            ))
        } else {
            Ok(())
        }
    }

    #[cfg(not(test))]
    fn fail_size_change_truncate_after_first_removed_block_for_test(
        &self,
        _removed_block_count: usize,
    ) -> VfsResult<()> {
        Ok(())
    }

    pub(super) fn confirmed_unbound(&self, ino: Ino) -> bool {
        // A stale link count or parent hint cannot establish absence. Keep
        // local work if even one binding remains possible or the index fails.
        matches!(self.sync_meta().has_authoritative_binding(ino), Ok(false))
    }

    fn heal_orphaned_dentry(&self, parent: Ino, name: &[u8], expected_ino: Ino) -> bool {
        let meta = self.sync_meta();
        let was_removed = match meta.remove_dangling_entry_if_matches(parent, name, expected_ino) {
            Ok(entry) => entry.is_some(),
            Err(err) => {
                warn!(parent, expected_ino, error = %err, "failed to repair dangling entry");
                return false;
            }
        };

        if matches!(
            meta.get_attr(expected_ino),
            Err(MetaError::InodeNotFound(_))
        ) {
            // Other links and open handles retain pending data, but the cached
            // attributes are stale whenever the authoritative inode is missing.
            if self.confirmed_unbound(expected_ino)
                && !self.handle_table.has_open_handle_or_release(expected_ino)
            {
                self.clear_pending_payloads_for_inode(expected_ino);
                self.clear_inode_incarnation(expected_ino);
                self.state
                    .namespace
                    .dirty_attrs
                    .lock()
                    .remove(&expected_ino);
            }
            self.invalidate_attr_read_cache([expected_ino]);
        }

        self.dentry_cache_invalidate(parent, name);
        self.bump_namespace_for_parents([parent]);
        was_removed
    }

    /// Heal a directory entry whose name still exists in metadata but whose inode vanished.
    ///
    /// Returns `true` when the dangling dentry was detected and repaired, and
    /// `false` when there was no repairable dangling reference.
    pub fn heal_dangling_entry_if_inode_missing(
        &self,
        parent: Ino,
        name: &[u8],
    ) -> VfsResult<bool> {
        let entry = match self.sync_meta().lookup(parent, name) {
            Ok(entry) => entry,
            Err(MetaError::EntryNotFound { .. }) => return Ok(false),
            Err(err) => return Err(VfsError::Meta(err)),
        };

        match self.sync_meta().get_attr(entry.ino) {
            Ok(_) => Ok(false),
            Err(MetaError::InodeNotFound(_)) => {
                Ok(self.heal_orphaned_dentry(parent, name, entry.ino))
            }
            Err(err) => Err(VfsError::Meta(err)),
        }
    }

    pub(super) fn lookup_component_impl(&self, parent: Ino, name: &[u8]) -> VfsResult<InodeAttr> {
        if let Some(registry) = self.projections()
            && let Some(result) = registry.lookup(self, parent, name)
        {
            return result;
        }
        self.lookup_local_component(parent, name)
    }

    pub(super) fn lookup_local_component(&self, parent: Ino, name: &[u8]) -> VfsResult<InodeAttr> {
        self.reject_snapshot_root(parent)?;
        self.enforce_access(parent, AccessLevel::ReadOnly)?;
        super::validate_component(name)?;
        self.reject_private_store_path(parent, name)?;
        if let Some(attr) = self
            .snapshot_roots
            .as_ref()
            .and_then(|roots| roots.lookup(parent, name))
        {
            return Ok(attr.clone());
        }
        if parent == super::ROOT_INO
            && let Some(attr) = self.visible_trash_root(name)?
        {
            return Ok(attr);
        }
        if self.is_trash_container_ino(parent)? {
            if let Some(attr) = self.trash_child_attr(parent, name)? {
                return Ok(attr);
            }
            if self.ignored_entry_has_retained_view(parent, name) {
                self.unlink_ignored_entry(parent, name);
                self.dentry_cache_insert_negative(parent, name);
                return Err(Self::ignored_entry_not_found(parent, name));
            }
            if let Some(ignored) = self.ignored_entry_lookup(parent, name) {
                return Ok(ignored.attr);
            }
            if parent >= super::FIRST_IGNORED_INO {
                return Err(Self::ignored_entry_not_found(parent, name));
            }
        }
        if parent >= super::FIRST_IGNORED_INO && self.is_retained_view_ino(parent) {
            if let Some(attr) = self.trash_subtree_child_attr(parent, name)? {
                return Ok(attr);
            }
            self.unlink_ignored_entry(parent, name);
            return Err(Self::ignored_entry_not_found(parent, name));
        }
        if parent == super::ROOT_INO && super::is_probable_trash_component(name) {
            self.dentry_cache_insert_negative(parent, name);
            return Err(Self::ignored_entry_not_found(parent, name));
        }
        if let Some(ignored) = self.ignored_entry_lookup(parent, name) {
            return Ok(ignored.attr);
        }
        if let Some(attr) = self.deferred_namespace_lookup(parent, name) {
            self.enforce_access(attr.ino, AccessLevel::ReadOnly)?;
            return Ok(self.with_deferred_parent_updates(attr));
        }
        if self.is_blocked_root_metadata_path(parent, name) {
            return Err(Self::ignored_entry_not_found(parent, name));
        }
        if self.ignored_dir_attr(parent).is_some() {
            return Err(Self::ignored_entry_not_found(parent, name));
        }
        if let Some(cached) = self.dentry_cache_lookup(parent, name) {
            match cached {
                super::DentryCacheValue::Positive(child_ino) => {
                    match self.getattr_unchecked(child_ino) {
                        Ok(attr) => {
                            self.enforce_access(child_ino, AccessLevel::ReadOnly)?;
                            return Ok(attr);
                        }
                        Err(VfsError::Meta(MetaError::InodeNotFound(_))) => {
                            // Retry the current binding without repairing a stale observation.
                            self.dentry_cache_invalidate(parent, name);
                        }
                        Err(err) => return Err(err),
                    }
                }
                super::DentryCacheValue::Negative => {
                    return Err(Self::ignored_entry_not_found(parent, name));
                }
            }
        }
        let parent_is_uncommitted_local_dir = {
            let inner = self.state.namespace.deferred.inner.lock();
            inner.locally_created_dirs.contains(&parent) && inner.attrs.contains_key(&parent)
        };
        if parent_is_uncommitted_local_dir {
            self.dentry_cache_insert_negative(parent, name);
            return Err(Self::ignored_entry_not_found(parent, name));
        }

        let observed = self.namespace_cache_token_for_parent(parent);
        if let Some(scratch_ino) = self.sync_meta().lookup_scratch_entry(parent, name)? {
            self.dentry_cache_insert_observed(
                parent,
                name,
                DentryCacheValue::Positive(scratch_ino),
                observed,
            );
            self.enforce_access(scratch_ino, AccessLevel::ReadOnly)?;
            return self.getattr_unchecked(scratch_ino);
        }
        if self.is_scratch_inode(parent)? {
            self.dentry_cache_insert_observed(parent, name, DentryCacheValue::Negative, observed);
            return Err(Self::ignored_entry_not_found(parent, name));
        }
        trace!(
            target: "studiofs_vfs::metadata_baseline::metadata_lookup",
            "VFS namespace metadata lookup"
        );
        let entry = match self.sync_meta().lookup(parent, name) {
            Ok(entry) => entry,
            Err(MetaError::EntryNotFound { .. }) => {
                self.dentry_cache_insert_observed(
                    parent,
                    name,
                    DentryCacheValue::Negative,
                    observed,
                );
                return Err(Self::ignored_entry_not_found(parent, name));
            }
            Err(err) => return Err(VfsError::Meta(err)),
        };
        // Missing attributes are not evidence that the name disappeared.
        // Propagate the inode miss so path resolution cannot cache a negative name.
        self.enforce_access(entry.ino, AccessLevel::ReadOnly)?;
        let attr = self.getattr_unchecked(entry.ino)?;
        self.dentry_cache_insert_observed(
            parent,
            name,
            DentryCacheValue::Positive(entry.ino),
            observed,
        );
        Ok(attr)
    }

    /// Resolve `name` in `parent` using POSIX namespace semantics.
    ///
    /// Returns the resolved `InodeAttr` or a metadata error when the entry is
    /// absent or blocked.
    pub fn lookup(&self, parent: Ino, name: &[u8]) -> VfsResult<InodeAttr> {
        if self.is_runtime_stats_file_name(parent, name) {
            return Ok(self.runtime_stats_file_attr());
        }
        self.namespace_resolver(NamespacePathStyle::Posix)
            .lookup_component(parent, name)
    }

    fn readdir_entries_and_attrs(
        &self,
        ino: Ino,
    ) -> VfsResult<(Vec<DirEntry>, HashMap<Ino, InodeAttr>)> {
        self.enforce_metadata_serving_lifecycle()?;
        let acl_epochs = self.acl_epochs();
        let parent_effective = self.effective_access_level(ino)?;
        if parent_effective == AccessLevel::NoAccess {
            return Ok((Vec::new(), HashMap::new()));
        }
        self.enforce_access(ino, AccessLevel::ReadOnly)?;
        if self.ignored_dir_attr(ino).is_some() {
            return Ok((Vec::new(), HashMap::new()));
        }

        if ino == super::ROOT_INO {
            self.ensure_trash_root_when_enabled()?;
        }

        let meta = self.sync_meta();
        let observed = self.namespace_cache_token_for_parent(ino);
        let is_scratch_dir = self.is_scratch_inode(ino)?;
        // Capture pending names before redb: settlement commits there before retiring them.
        let deferred_children = if is_scratch_dir {
            Vec::new()
        } else {
            let inner = self.state.namespace.deferred.inner.lock();
            inner
                .entries
                .iter()
                .filter(|(key, _)| key.parent == ino)
                .filter_map(|(key, child_ino)| {
                    inner
                        .attrs
                        .get(child_ino)
                        .map(|attr| (key.name.as_ref().to_vec(), attr.clone()))
                })
                .collect::<Vec<_>>()
        };
        trace!(
            target: "studiofs_vfs::metadata_baseline::readdir",
            "VFS readdir"
        );
        let mut entries = if is_scratch_dir {
            Vec::new()
        } else {
            meta.readdir(ino)?
        };
        let scratch_children = meta.readdir_scratch(ino)?;
        let show_trash_root = if ino == super::ROOT_INO {
            let show = self.trash_root_is_listed()?;
            let profile = self.native_trash_profile();
            entries.retain(|entry| {
                !super::is_blocked_root_macos_metadata(&entry.name)
                    && (!super::is_probable_trash_component(&entry.name)
                        || (show && profile.matches_root_name(&entry.name)))
                    && entry.name.as_slice() != super::retained_views::PRIVATE_STORE_NAME
            });
            show
        } else {
            false
        };

        let mut confirmed_entry_inos = HashSet::new();
        let mut scratch_entry_inos = HashSet::new();
        let mut attrs_by_ino = HashMap::new();
        let merges_extra_sources = !deferred_children.is_empty() || !scratch_children.is_empty();
        if merges_extra_sources {
            let mut existing_names = entries
                .iter()
                .map(|entry| entry.name.clone())
                .collect::<HashSet<_>>();
            for (name, attr) in deferred_children {
                if existing_names.contains(&name) {
                    continue;
                }
                existing_names.insert(name.clone());
                entries.push(DirEntry {
                    name,
                    ino: attr.ino,
                    kind: attr.kind,
                });
                confirmed_entry_inos.insert(attr.ino);
                attrs_by_ino.insert(attr.ino, attr);
            }
            if !scratch_children.is_empty() {
                let dirty_attrs = self.state.namespace.dirty_attrs.lock();
                for (name, attr) in scratch_children {
                    if existing_names.contains(&name) {
                        continue;
                    }
                    existing_names.insert(name.clone());
                    let effective_attr = dirty_attrs.get(&attr.ino).cloned().unwrap_or(attr);
                    entries.push(DirEntry {
                        name,
                        ino: effective_attr.ino,
                        kind: effective_attr.kind,
                    });
                    scratch_entry_inos.insert(effective_attr.ino);
                    confirmed_entry_inos.insert(effective_attr.ino);
                    attrs_by_ino.insert(effective_attr.ino, effective_attr);
                }
            }
            // Keep merged tracked + deferred + scratch entries in a deterministic
            // byte order so paginated readdir offsets stay stable. A tracked-only
            // listing keeps the metadata order.
            entries.sort_by(|a, b| a.name.cmp(&b.name));
        }
        if !entries.is_empty() {
            let child_inos = entries
                .iter()
                .map(|entry| entry.ino)
                .take(self.readdir_attr_batch_max_inodes)
                .collect::<Vec<_>>();
            let observed_attrs = self
                .state
                .namespace
                .attr_read_cache
                .lock()
                .observe_attributes();
            let mut local_attr_inos = attrs_by_ino.keys().copied().collect::<HashSet<_>>();
            {
                let dirty_attrs = self.state.namespace.dirty_attrs.lock();
                local_attr_inos.extend(
                    entries
                        .iter()
                        .filter(|entry| dirty_attrs.contains_key(&entry.ino))
                        .map(|entry| entry.ino),
                );
            }
            for entry in &entries {
                if !local_attr_inos.contains(&entry.ino) {
                    continue;
                }
                // `readdir_with_attrs` overlays pending parent updates on every source once.
                match self.getattr_base_unchecked(entry.ino) {
                    Ok(attr) => {
                        attrs_by_ino.insert(entry.ino, attr);
                        confirmed_entry_inos.insert(entry.ino);
                    }
                    Err(VfsError::Meta(MetaError::InodeNotFound(_))) => {
                        attrs_by_ino.remove(&entry.ino);
                    }
                    Err(error) => return Err(error),
                }
            }
            let mut attrs = Vec::new();
            let attr_batch_len = self
                .readdir_attr_batch_chunk
                .min(self.readdir_attr_batch_max_inodes)
                .max(1);
            let clean_child_inos = child_inos
                .into_iter()
                .filter(|child_ino| !local_attr_inos.contains(child_ino))
                .collect::<Vec<_>>();
            for chunk in clean_child_inos.chunks(attr_batch_len) {
                trace!(
                    target: "studiofs_vfs::metadata_baseline::get_attrs_batch",
                    "VFS batched attribute lookup"
                );
                attrs.extend(meta.get_attrs_batch(chunk)?);
            }
            attrs_by_ino.extend(attrs.into_iter().map(|attr| (attr.ino, attr)));
            confirmed_entry_inos.extend(attrs_by_ino.keys().copied());
            let now = Instant::now();
            let mut attr_cache = self.state.namespace.attr_read_cache.lock();
            for entry in entries.iter().take(self.readdir_attr_batch_max_inodes) {
                if !attr_cache.attributes_unchanged(entry.ino, observed_attrs) {
                    continue;
                }
                if !local_attr_inos.contains(&entry.ino)
                    && !self.should_bypass_bridge_entry_cache(entry.ino)
                    && let Some(attr) = attrs_by_ino.get(&entry.ino)
                {
                    attr_cache.put(entry.ino, attr.clone(), ATTR_CACHE_TTL, now);
                } else {
                    attr_cache.remove(entry.ino);
                }
            }
            drop(attr_cache);
        }

        if ino == super::ROOT_INO {
            let profile = self.native_trash_profile();
            if let Some(trash_ino) = self.trash_root_ino()?
                && let Some(attr) = attrs_by_ino.get_mut(&trash_ino)
            {
                *attr = self.normalize_trash_root_attr(attr.clone());
            }
            if show_trash_root
                && !entries
                    .iter()
                    .any(|entry| profile.matches_root_name(&entry.name))
                && let Some(trash_attr) = self.visible_trash_root(&profile.root_name())?
            {
                entries.push(DirEntry {
                    name: profile.root_name(),
                    ino: trash_attr.ino,
                    kind: trash_attr.kind,
                });
                attrs_by_ino.insert(trash_attr.ino, trash_attr);
            }
        }

        let child_inos = entries.iter().map(|entry| entry.ino).collect::<Vec<_>>();
        let rules = meta.get_acl_rules_batch(&child_inos, &self.acl_principal)?;
        let mut cache_updates = Vec::with_capacity(entries.len());
        entries.retain(|entry| {
            let level = rules.get(&entry.ino).copied().unwrap_or(parent_effective);
            cache_updates.push((entry.ino, level));
            level != AccessLevel::NoAccess
        });
        self.cache_effective_access_levels(cache_updates, acl_epochs);

        let mut needs_generation_bump = false;
        for entry in &entries {
            if !confirmed_entry_inos.contains(&entry.ino) {
                continue;
            }
            match self.dentry_cache_lookup(ino, &entry.name) {
                Some(DentryCacheValue::Positive(cached_ino)) if cached_ino == entry.ino => {}
                Some(_) => {
                    needs_generation_bump = true;
                    break;
                }
                None => {}
            }
        }
        if needs_generation_bump {
            self.bump_directory_generation(ino);
        }
        for entry in &entries {
            if !confirmed_entry_inos.contains(&entry.ino) {
                continue;
            }
            self.dentry_cache_insert_observed(
                ino,
                &entry.name,
                DentryCacheValue::Positive(entry.ino),
                observed,
            );
        }

        let file_children: Vec<DirAccessEntry<'_>> = entries
            .iter()
            .filter(|e| e.kind == FileType::RegularFile && !scratch_entry_inos.contains(&e.ino))
            .map(|e| DirAccessEntry::new(e.ino, &e.name))
            .collect();
        if !file_children.is_empty() {
            self.dir_prefetch.on_readdir_entries(ino, file_children);
        }

        self.append_snapshot_roots(ino, &mut entries, &mut attrs_by_ino)?;
        if let Some(registry) = self.projections() {
            registry.append(self, ino, &mut entries, &mut attrs_by_ino);
        }
        Ok((entries, attrs_by_ino))
    }

    pub(crate) fn append_snapshot_roots(
        &self,
        parent: Ino,
        entries: &mut Vec<DirEntry>,
        attrs: &mut HashMap<Ino, InodeAttr>,
    ) -> VfsResult<()> {
        if let Some(roots) = &self.snapshot_roots {
            let mut children = roots.children(parent).peekable();
            if children.peek().is_some() {
                self.enforce_access(parent, AccessLevel::ReadOnly)?;
            }
            for (root, attr) in children {
                entries.push(DirEntry {
                    name: root.name.clone(),
                    ino: attr.ino,
                    kind: attr.kind,
                });
                attrs.insert(attr.ino, attr.clone());
            }
        }
        Ok(())
    }

    /// Return the coherence observation for a bridge-side directory snapshot.
    pub fn directory_enumeration_observation(
        &self,
        ino: Ino,
    ) -> VfsResult<super::DirectoryEnumerationObservation> {
        self.check_snapshot_directory(ino)?;
        let acl_epochs = self.acl_epochs();
        let access_level = self.effective_access_level(ino)?;
        let namespace = self.namespace_cache_token_for_parent(ino);
        Ok(super::DirectoryEnumerationObservation {
            namespace_epoch: namespace.namespace_epoch,
            directory_generation: namespace.parent_generation,
            attribute_generation: self
                .state
                .namespace
                .attribute_generation
                .load(Ordering::Acquire),
            acl_epoch: acl_epochs.acl_epoch,
            acl_namespace_epoch: acl_epochs.acl_namespace_epoch,
            access_level: access_level as u8,
        })
    }

    /// Read directory entries from `ino` with namespace filtering and access checks.
    ///
    /// The method applies ACL filtering, skips inaccessible entries, drops platform/root
    /// blocked entries when necessary, and hydrates the attribute cache.
    pub fn readdir(&self, ino: Ino) -> VfsResult<Vec<DirEntry>> {
        self.reject_snapshot_root(ino)?;
        if super::byos::contains(ino)
            && let Some(registry) = self.projections()
        {
            return registry.list(self, ino, false).map(|(entries, _)| entries);
        }
        self.reject_private_store_dir(ino)?;
        if let Some(listing) = self.trash_container_listing(ino)? {
            return Ok(listing
                .into_iter()
                .map(|(name, attr)| DirEntry {
                    name,
                    ino: attr.ino,
                    kind: attr.kind,
                })
                .collect());
        }
        if self.is_synthesized_ignored_ino(ino)
            && let Some(listing) = self.trash_subtree_listing(ino)?
        {
            return Ok(listing
                .into_iter()
                .map(|(name, attr)| DirEntry {
                    name,
                    ino: attr.ino,
                    kind: attr.kind,
                })
                .collect());
        }
        let (entries, _) = self.readdir_entries_and_attrs(ino)?;
        Ok(entries)
    }

    /// Read directory entries and child attributes from the same metadata batch.
    pub fn readdir_with_attrs(&self, ino: Ino) -> VfsResult<Vec<super::DirEntryWithAttr>> {
        self.reject_snapshot_root(ino)?;
        if super::byos::contains(ino)
            && let Some(registry) = self.projections()
        {
            let (entries, mut attrs) = registry.list(self, ino, true)?;
            return Ok(entries
                .into_iter()
                .map(|entry| super::DirEntryWithAttr {
                    attr: attrs.remove(&entry.ino),
                    entry,
                })
                .collect());
        }
        self.reject_private_store_dir(ino)?;
        if let Some(listing) = self.trash_container_listing(ino)? {
            return Ok(listing
                .into_iter()
                .map(|(name, attr)| super::DirEntryWithAttr {
                    entry: DirEntry {
                        name,
                        ino: attr.ino,
                        kind: attr.kind,
                    },
                    attr: Some(attr),
                })
                .collect());
        }
        if self.is_synthesized_ignored_ino(ino)
            && let Some(listing) = self.trash_subtree_listing(ino)?
        {
            return Ok(listing
                .into_iter()
                .map(|(name, attr)| super::DirEntryWithAttr {
                    entry: DirEntry {
                        name,
                        ino: attr.ino,
                        kind: attr.kind,
                    },
                    attr: Some(attr),
                })
                .collect());
        }
        self.readdir_with_attrs_unguarded(ino)
    }

    /// `readdir_with_attrs` without the private-store guard; only restore copies use it.
    pub(super) fn readdir_with_attrs_unguarded(
        &self,
        ino: Ino,
    ) -> VfsResult<Vec<super::DirEntryWithAttr>> {
        let (entries, mut attrs_by_ino) = self.readdir_entries_and_attrs(ino)?;
        let deferred = self.state.namespace.deferred.inner.lock();
        Ok(entries
            .into_iter()
            .map(|entry| {
                let mut attr = attrs_by_ino.remove(&entry.ino);
                if let Some(attr) = attr
                    .as_mut()
                    .filter(|attr| attr.kind == FileType::Directory)
                {
                    deferred.apply_parent_update(attr);
                }
                super::DirEntryWithAttr { entry, attr }
            })
            .collect())
    }

    fn heal_dangling_directory_children(&self, dir_ino: Ino) -> VfsResult<(usize, Vec<Ino>, bool)> {
        let meta = self.sync_meta();
        let entries = meta.readdir(dir_ino)?;
        if entries.is_empty() {
            return Ok((0, Vec::new(), false));
        }
        #[cfg(test)]
        if let Some(hook) = RMDIR_AFTER_DANGLING_SNAPSHOT_HOOK.with(|hook| hook.borrow_mut().take())
        {
            hook();
        }

        let inflight_delete_inos = entries
            .iter()
            .filter(|entry| self.state.file_session.has_delete_inflight(entry.ino))
            .map(|entry| entry.ino)
            .collect::<Vec<_>>();
        let child_inos = entries.iter().map(|entry| entry.ino).collect::<Vec<_>>();
        let mut live_inos = HashSet::new();
        let attr_batch_len = self
            .readdir_attr_batch_chunk
            .min(self.readdir_attr_batch_max_inodes)
            .max(1);
        for chunk in child_inos.chunks(attr_batch_len) {
            live_inos.extend(
                meta.get_attrs_batch(chunk)?
                    .into_iter()
                    .map(|attr| attr.ino),
            );
        }

        let mut healed = 0;
        let mut observed_missing_child = false;
        for entry in entries {
            if live_inos.contains(&entry.ino) {
                continue;
            }
            observed_missing_child = true;
            if self.heal_orphaned_dentry(dir_ino, &entry.name, entry.ino) {
                healed += 1;
            }
        }
        Ok((healed, inflight_delete_inos, observed_missing_child))
    }

    fn resolve_unlink_target(
        &self,
        meta: &Arc<dyn VfsMeta>,
        parent: Ino,
        name: &[u8],
    ) -> VfsResult<UnlinkTarget> {
        let entry = meta.lookup(parent, name)?;
        Ok(UnlinkTarget {
            ino: entry.ino,
            open_handles: self.handle_table.open_count(entry.ino),
        })
    }

    fn unlink_with_open_handles(
        &self,
        meta: &Arc<dyn VfsMeta>,
        parent: Ino,
        name: &[u8],
        target: UnlinkTarget,
    ) -> VfsResult<Option<InodeAttr>> {
        let attr = match meta.unlink_open_handle(parent, name) {
            Ok(attr) => attr,
            Err(MetaError::InodeNotFound(_)) => {
                self.heal_orphaned_dentry(parent, name, target.ino);
                return Ok(None);
            }
            Err(MetaError::IsADirectory(_)) => {
                return Err(VfsError::Meta(MetaError::IsADirectory(target.ino)));
            }
            Err(err) => return Err(VfsError::Meta(err)),
        };
        if attr.nlink > 0 {
            // Another name still references the inode: the last close must
            // not run deleted-inode cleanup.
            return Ok(Some(attr));
        }
        self.retire_os_cache_inode(attr.ino);
        self.mark_inode_deleted_for_uploads(attr.ino);

        self.handle_table.mark_orphan(target.ino);
        debug!(
            "unlink ino={}: {} open handles, deferred cleanup (orphan)",
            target.ino, target.open_handles
        );
        Ok(Some(attr))
    }

    async fn unlink_without_open_handles(
        &self,
        meta: &Arc<dyn VfsMeta>,
        parent: Ino,
        name: &[u8],
        target: UnlinkTarget,
    ) -> VfsResult<Option<InodeAttr>> {
        let pre_unlink_object_ids = self
            .regular_file_graph_usage(meta, target.ino)
            .map(|usage| usage.object_ids)
            .unwrap_or_default();
        let attr = match meta.unlink(parent, name) {
            Ok(attr) => attr,
            Err(MetaError::InodeNotFound(_)) => {
                self.heal_orphaned_dentry(parent, name, target.ino);
                return Ok(None);
            }
            Err(err) => return Err(VfsError::Meta(err)),
        };

        if attr.nlink == 0 {
            self.retire_os_cache_inode(attr.ino);
            self.cleanup_deleted_inode_storage(
                meta,
                attr.ino,
                attr.size,
                "unlink",
                pre_unlink_object_ids,
            )
            .await?;
        } else {
            info!(
                "unlink ino={}: nlink={}, keeping inode alive (hardlink)",
                attr.ino, attr.nlink
            );
        }

        Ok(Some(attr))
    }

    /// Create a new hard link named `new_name` under `new_parent` for `ino`.
    ///
    /// In ignored-path mode, this records a synthetic ignored entry so namespace
    /// behavior remains consistent while avoiding metadata mutations.
    pub fn link(&self, ino: Ino, new_parent: Ino, new_name: &[u8]) -> VfsResult<InodeAttr> {
        self.run_sync_future(self.link_inner(ino, new_parent, new_name))
    }

    pub(super) async fn link_inner(
        &self,
        ino: Ino,
        new_parent: Ino,
        new_name: &[u8],
    ) -> VfsResult<InodeAttr> {
        let namespace_mutations = self.namespace_mutations();
        if self.is_runtime_stats_file_ino(ino) {
            return Err(Self::runtime_stats_access_denied_error());
        }
        self.enforce_access(ino, AccessLevel::ReadOnly)?;
        self.enforce_access(new_parent, AccessLevel::ReadWrite)?;
        validate_name(new_name)?;
        self.reject_reserved_entry_creation(new_parent, new_name)?;
        if self.is_retained_view_ino(ino)
            || self.is_retained_view_ino(new_parent)
            || self.is_trash_container_ino(ino)?
            || self.is_trash_container_ino(new_parent)?
        {
            return Err(VfsError::OperationNotSupported);
        }
        if self.is_scratch_inode(ino)? || self.is_scratch_inode(new_parent)? {
            return Err(VfsError::CrossDevice);
        }
        if self.should_ignore_regular_file_path(new_parent, new_name) {
            let source_attr = self.getattr(ino)?;
            let ignored = self.create_public_ignored_entry(
                new_parent,
                new_name,
                source_attr.uid,
                source_attr.gid,
                source_attr.mode,
                FileType::RegularFile,
            );
            let ignored = self
                .update_ignored_entry(ignored.ino, |attr| {
                    attr.size = source_attr.size;
                    attr.committed_size = source_attr.committed_size;
                    attr.atime = source_attr.atime;
                    attr.mtime = source_attr.mtime;
                    attr.ctime = source_attr.ctime;
                    attr.crtime = source_attr.crtime;
                })
                .unwrap_or(ignored);
            namespace_mutations.record_ignored_insertion(new_parent, std::iter::empty());
            return Ok(ignored);
        }
        // `sync_meta().link` only knows committed inodes and dentries: settle
        // pending creates of the source and the target parent first.
        self.wait_for_deferred_namespace_create(ino).await?;
        self.wait_for_deferred_namespace_create(new_parent).await?;
        self.reject_pending_deferred_entry(new_parent, new_name)?;
        if self
            .sync_meta()
            .lookup_scratch_entry(new_parent, new_name)?
            .is_some()
        {
            return Err(VfsError::Meta(MetaError::EntryExists {
                parent: new_parent,
                name: String::from_utf8_lossy(new_name).into_owned(),
            }));
        }
        let session = self
            .state
            .file_session
            .enter_op(ino, FileSessionOperation::Write)
            .await;
        let result = (|| {
            // `sync_meta().link` only knows the committed metadata snapshot.
            // Serialize the merge with writes, release, and other links, then
            // preserve the effective local-first size/epoch fields.
            let mut visible_attr = self.getattr(ino)?;
            let attr = self.sync_meta().link(ino, new_parent, new_name)?;
            namespace_mutations.record_insertion(new_parent, new_name, ino, [ino]);
            self.bump_acl_namespace_epoch();
            visible_attr.nlink = attr.nlink;
            visible_attr.ctime = attr.ctime;
            self.record_committed_link_change(ino, attr.nlink, Some(attr.ctime));
            self.invalidate_attr_read_cache([ino]);
            self.state.namespace.attr_read_cache.lock().put(
                ino,
                visible_attr.clone(),
                ATTR_CACHE_TTL,
                Instant::now(),
            );
            self.sync_meta().request_eager_flush();
            Ok(visible_attr)
        })();
        drop(session);
        self.state.file_session.gc_if_idle(ino);
        result
    }

    /// Create a regular file under `parent`.
    ///
    /// Applies name validation, handles ignored-path routing, sets up the initial
    /// incarnation state for upload, and returns the created inode attributes.
    pub fn create(
        &self,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> VfsResult<InodeAttr> {
        let _timer = VfsForegroundWriteTimer::new(self, VfsForegroundWriteOp::Create);
        self.create_with_metadata_flush(parent, name, uid, gid, mode, true)
    }

    /// Create a regular file without forcing a foreground metadata flush.
    pub fn create_deferred_metadata_flush(
        &self,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> VfsResult<InodeAttr> {
        let _timer = VfsForegroundWriteTimer::new(self, VfsForegroundWriteOp::Create);
        self.create_with_metadata_flush(parent, name, uid, gid, mode, false)
    }

    fn create_scratch_namespace_entry(
        &self,
        operation: &super::misc_ops::MutatingOperationAdmission<'_>,
        namespace_mutations: &super::namespace::NamespaceMutationOps<'_>,
        spec: ScratchCreateSpec<'_>,
    ) -> VfsResult<InodeAttr> {
        let ScratchCreateSpec {
            parent,
            name,
            kind,
            uid,
            gid,
            mode,
        } = spec;
        if self.has_deferred_namespace_metadata(parent) {
            self.run_sync_future_with_admission(
                operation,
                self.drain_deferred_namespace_metadata_for_barrier(),
            )?;
        }
        self.reject_pending_deferred_entry(parent, name)?;
        let ino = self.reserve_namespace_ino()?;
        let attr = match kind {
            FileType::RegularFile => InodeAttr::new_file(ino, parent, uid, gid, mode & 0o7777),
            FileType::Directory => InodeAttr::new_dir(ino, parent, uid, gid, mode & 0o7777),
            FileType::Symlink => InodeAttr::new_symlink(ino, parent, uid, gid, 0),
        };
        if let Err(error) = self.sync_meta().create_scratch_entry(parent, name, &attr) {
            self.return_reserved_namespace_ino(ino);
            return Err(VfsError::Meta(error));
        }
        namespace_mutations.record_scratch_insertion(parent, name, attr.ino, std::iter::empty());
        Ok(attr)
    }

    fn is_scratch_descendant_of(
        &self,
        candidate_parent: Ino,
        ancestor_dir: Ino,
    ) -> VfsResult<bool> {
        const MAX_SCRATCH_ANCESTOR_HOPS: usize = 1024;
        let mut current = candidate_parent;
        for _ in 0..MAX_SCRATCH_ANCESTOR_HOPS {
            if current == 0 || current == super::ROOT_INO {
                return Ok(false);
            }
            if current == ancestor_dir {
                return Ok(true);
            }
            match self.sync_meta().get_scratch_attr(current) {
                Ok(attr) if attr.parent == current => return Ok(false),
                Ok(attr) => current = attr.parent,
                // The walk left the scratch subtree; tracked ancestors cannot
                // be inside a scratch directory.
                Err(MetaError::InodeNotFound(_)) => return Ok(false),
                Err(error) => return Err(VfsError::Meta(error)),
            }
        }
        // A chain this deep is corrupt or cyclic; refuse rather than allow a
        // move that could detach a subtree.
        Err(VfsError::InvalidName(
            "scratch directory ancestry exceeds the supported depth".to_string(),
        ))
    }

    fn create_with_metadata_flush(
        &self,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
        request_eager_flush: bool,
    ) -> VfsResult<InodeAttr> {
        let operation = self.try_mutating_operation_admission()?;
        let namespace_mutations = self.namespace_mutations();
        self.enforce_access(parent, AccessLevel::ReadWrite)?;
        validate_name(name)?;
        self.reject_reserved_entry_creation(parent, name)?;
        if self.is_retained_view_ino(parent) {
            return Err(VfsError::OperationNotSupported);
        }
        if self.is_active_retained_sidecar_name(parent, name)? {
            return Err(VfsError::Meta(MetaError::EntryExists {
                parent,
                name: String::from_utf8_lossy(name).into_owned(),
            }));
        }
        if self.should_ignore_regular_file_path(parent, name) {
            let attr = self.create_public_ignored_entry(
                parent,
                name,
                uid,
                gid,
                mode,
                FileType::RegularFile,
            );
            namespace_mutations.record_ignored_insertion(parent, std::iter::empty());
            return Ok(attr);
        }
        if self.is_trash_container_ino(parent)? {
            return Err(VfsError::OperationNotSupported);
        }
        if self.classify_new_entry(parent, name, false)?
            == crate::scratch_rules::ScratchClass::Scratch
        {
            return self.create_scratch_namespace_entry(
                &operation,
                &namespace_mutations,
                ScratchCreateSpec {
                    parent,
                    name,
                    kind: FileType::RegularFile,
                    uid,
                    gid,
                    mode,
                },
            );
        }
        if self
            .sync_meta()
            .lookup_scratch_entry(parent, name)?
            .is_some()
        {
            return Err(VfsError::Meta(MetaError::EntryExists {
                parent,
                name: String::from_utf8_lossy(name).into_owned(),
            }));
        }
        let attr = self.observe_metadata_commit(|| {
            let ino = self.reserve_namespace_ino()?;
            self.observe_namespace_mutation(|| {
                self.sync_meta()
                    .create_file_with_ino(ino, parent, name, uid, gid, mode & 0o7777)
            })
        })?;
        self.record_namespace_create_completed();
        self.state.incarnation.inode_incarnations.lock().insert(
            attr.ino,
            InodeIncarnationState {
                committed_incarnation: None,
                pending_incarnation: Some(PendingIncarnation {
                    content_epoch: attr.content_epoch,
                    size: attr.size,
                    base_size: 0,
                }),
                upload_state: VfsUploadState::Uploading,
            },
        );
        namespace_mutations.record_insertion(parent, name, attr.ino, std::iter::empty());
        if request_eager_flush {
            self.sync_meta().request_eager_flush();
        }
        Ok(attr)
    }

    fn reject_existing_deferred_or_persisted_entry(
        &self,
        parent: Ino,
        name: &[u8],
    ) -> VfsResult<()> {
        self.reject_pending_deferred_entry(parent, name)?;
        if let Some(cached) = self.dentry_cache_lookup(parent, name) {
            return match cached {
                DentryCacheValue::Negative => Ok(()),
                DentryCacheValue::Positive(_) => Err(VfsError::Meta(MetaError::EntryExists {
                    parent,
                    name: String::from_utf8_lossy(name).into_owned(),
                })),
            };
        }
        if self
            .sync_meta()
            .lookup_scratch_entry(parent, name)?
            .is_some()
        {
            return Err(VfsError::Meta(MetaError::EntryExists {
                parent,
                name: String::from_utf8_lossy(name).into_owned(),
            }));
        }
        match self.sync_meta().lookup(parent, name) {
            Ok(_) => Err(VfsError::Meta(MetaError::EntryExists {
                parent,
                name: String::from_utf8_lossy(name).into_owned(),
            })),
            Err(MetaError::EntryNotFound { .. }) => Ok(()),
            Err(error) => Err(VfsError::Meta(error)),
        }
    }

    /// Creates a file in the in-memory namespace and defers the metadata commit.
    pub fn create_with_deferred_metadata_admission(
        self: &Arc<Self>,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
        runtime: &tokio::runtime::Handle,
    ) -> VfsResult<InodeAttr> {
        let _timer = VfsForegroundWriteTimer::new(self, VfsForegroundWriteOp::Create);
        let operation = self.try_mutating_operation_admission()?;
        let namespace_mutations = self.namespace_mutations();
        self.enforce_access(parent, AccessLevel::ReadWrite)?;
        self.ensure_no_deferred_namespace_error(parent)?;
        validate_name(name)?;
        self.reject_reserved_entry_creation(parent, name)?;
        if self.is_retained_view_ino(parent) {
            return Err(VfsError::OperationNotSupported);
        }
        if self.is_active_retained_sidecar_name(parent, name)? {
            return Err(VfsError::Meta(MetaError::EntryExists {
                parent,
                name: String::from_utf8_lossy(name).into_owned(),
            }));
        }
        if self.should_ignore_regular_file_path(parent, name) {
            let attr = self.create_public_ignored_entry(
                parent,
                name,
                uid,
                gid,
                mode,
                FileType::RegularFile,
            );
            namespace_mutations.record_ignored_insertion(parent, std::iter::empty());
            return Ok(attr);
        }
        if self.is_trash_container_ino(parent)? {
            return Err(VfsError::OperationNotSupported);
        }
        if self.classify_new_entry(parent, name, false)?
            == crate::scratch_rules::ScratchClass::Scratch
        {
            return self.create_scratch_namespace_entry(
                &operation,
                &namespace_mutations,
                ScratchCreateSpec {
                    parent,
                    name,
                    kind: FileType::RegularFile,
                    uid,
                    gid,
                    mode,
                },
            );
        }
        self.reject_existing_deferred_or_persisted_entry(parent, name)?;
        self.ensure_deferred_namespace_admission(
            std::mem::size_of::<DeferredNamespaceOp>() + name.len(),
        )?;

        let ino = self.reserve_namespace_ino()?;
        let attr = InodeAttr::new_file(ino, parent, uid, gid, mode & 0o7777);
        let enqueue_result = self.enqueue_deferred_namespace_op(
            Some(DeferredNamespaceKey::new(parent, name)),
            attr.clone(),
            DeferredNamespaceOp::CreateFile {
                attr: attr.clone(),
                parent,
                name: name.to_vec(),
                uid,
                gid,
                mode: mode & 0o7777,
            },
        );
        if let Err(error) = enqueue_result {
            self.return_reserved_namespace_ino(attr.ino);
            return Err(error);
        }
        self.state.incarnation.inode_incarnations.lock().insert(
            attr.ino,
            InodeIncarnationState {
                committed_incarnation: None,
                pending_incarnation: Some(PendingIncarnation {
                    content_epoch: attr.content_epoch,
                    size: attr.size,
                    base_size: 0,
                }),
                upload_state: VfsUploadState::Uploading,
            },
        );
        namespace_mutations.record_insertion(parent, name, attr.ino, std::iter::empty());
        self.schedule_deferred_namespace_metadata_drain(runtime);
        Ok(attr)
    }

    fn reject_trash_container_mkdir(&self, parent: Ino, name: &[u8]) -> VfsResult<()> {
        let Some(role) = self.trash_container_role(parent)? else {
            return Ok(());
        };
        let exists = match role {
            super::retained_views::TrashContainerRole::LinuxRoot(_) => {
                name == b"files" || name == b"info" || name == b"expunged"
            }
            super::retained_views::TrashContainerRole::MacOsRoot(_) => {
                matches!(self.native_trash_profile(), super::NativeTrashProfile::MacOs { uid } if name == uid.to_string().as_bytes())
            }
            _ => false,
        };
        if exists {
            return Err(VfsError::Meta(MetaError::EntryExists {
                parent,
                name: String::from_utf8_lossy(name).into_owned(),
            }));
        }
        Err(VfsError::OperationNotSupported)
    }

    /// Create a directory under `parent`.
    ///
    /// Applies name validation, handles ignored-path routing, records namespace
    /// mutations, and returns the created directory attributes.
    pub fn mkdir(
        &self,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> VfsResult<InodeAttr> {
        let _timer = VfsForegroundWriteTimer::new(self, VfsForegroundWriteOp::Mkdir);
        let operation = self.try_mutating_operation_admission()?;
        let namespace_mutations = self.namespace_mutations();
        self.enforce_access(parent, AccessLevel::ReadWrite)?;
        validate_name(name)?;
        self.reject_reserved_entry_creation(parent, name)?;
        if self.is_retained_view_ino(parent) {
            return Err(VfsError::OperationNotSupported);
        }
        self.reject_trash_container_mkdir(parent, name)?;
        if self.should_ignore_directory_path(parent, name) {
            let attr =
                self.create_public_ignored_entry(parent, name, uid, gid, mode, FileType::Directory);
            namespace_mutations.record_ignored_insertion(parent, std::iter::empty());
            return Ok(attr);
        }
        if self.classify_new_entry(parent, name, true)?
            == crate::scratch_rules::ScratchClass::Scratch
        {
            return self.create_scratch_namespace_entry(
                &operation,
                &namespace_mutations,
                ScratchCreateSpec {
                    parent,
                    name,
                    kind: FileType::Directory,
                    uid,
                    gid,
                    mode,
                },
            );
        }
        if self
            .sync_meta()
            .lookup_scratch_entry(parent, name)?
            .is_some()
        {
            return Err(VfsError::Meta(MetaError::EntryExists {
                parent,
                name: String::from_utf8_lossy(name).into_owned(),
            }));
        }
        let attr = self.observe_metadata_commit(|| {
            let ino = self.reserve_namespace_ino()?;
            self.observe_namespace_mutation(|| {
                self.sync_meta()
                    .create_dir_with_ino(ino, parent, name, uid, gid, mode & 0o7777)
            })
        })?;
        self.record_namespace_create_completed();
        self.state
            .namespace
            .deferred
            .inner
            .lock()
            .locally_created_dirs
            .insert(attr.ino);
        namespace_mutations.record_insertion(parent, name, attr.ino, std::iter::empty());
        self.sync_meta().request_eager_flush();
        Ok(attr)
    }

    /// Creates a directory in the in-memory namespace and defers the metadata commit.
    pub fn mkdir_with_deferred_metadata_admission(
        self: &Arc<Self>,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
        runtime: &tokio::runtime::Handle,
    ) -> VfsResult<InodeAttr> {
        let _timer = VfsForegroundWriteTimer::new(self, VfsForegroundWriteOp::Mkdir);
        let operation = self.try_mutating_operation_admission()?;
        let namespace_mutations = self.namespace_mutations();
        self.enforce_access(parent, AccessLevel::ReadWrite)?;
        self.ensure_no_deferred_namespace_error(parent)?;
        validate_name(name)?;
        self.reject_reserved_entry_creation(parent, name)?;
        if self.is_retained_view_ino(parent) {
            return Err(VfsError::OperationNotSupported);
        }
        self.reject_trash_container_mkdir(parent, name)?;
        if self.should_ignore_directory_path(parent, name) {
            let attr =
                self.create_public_ignored_entry(parent, name, uid, gid, mode, FileType::Directory);
            namespace_mutations.record_ignored_insertion(parent, std::iter::empty());
            return Ok(attr);
        }
        if self.classify_new_entry(parent, name, true)?
            == crate::scratch_rules::ScratchClass::Scratch
        {
            return self.create_scratch_namespace_entry(
                &operation,
                &namespace_mutations,
                ScratchCreateSpec {
                    parent,
                    name,
                    kind: FileType::Directory,
                    uid,
                    gid,
                    mode,
                },
            );
        }
        self.reject_existing_deferred_or_persisted_entry(parent, name)?;
        self.ensure_deferred_namespace_admission(
            std::mem::size_of::<DeferredNamespaceOp>() + name.len(),
        )?;

        let ino = self.reserve_namespace_ino()?;
        let attr = InodeAttr::new_dir(ino, parent, uid, gid, mode & 0o7777);
        let enqueue_result = self.enqueue_deferred_namespace_op(
            Some(DeferredNamespaceKey::new(parent, name)),
            attr.clone(),
            DeferredNamespaceOp::CreateDir {
                attr: attr.clone(),
                parent,
                name: name.to_vec(),
                uid,
                gid,
                mode: mode & 0o7777,
            },
        );
        if let Err(error) = enqueue_result {
            self.return_reserved_namespace_ino(attr.ino);
            return Err(error);
        }
        self.state
            .namespace
            .deferred
            .inner
            .lock()
            .locally_created_dirs
            .insert(attr.ino);
        namespace_mutations.record_insertion(parent, name, attr.ino, std::iter::empty());
        self.schedule_deferred_namespace_metadata_drain(runtime);
        Ok(attr)
    }

    /// Create a symlink entry under `parent` named `name` pointing to `target`.
    ///
    /// This does not wait for deferred namespace metadata: a parent whose
    /// deferred create is still pending is not known to committed metadata and
    /// yields `EntryNotFound`. Callers that own a bounded, cancellable wait
    /// retry on top of this; others use
    /// [`Self::symlink_after_deferred_parent`].
    pub fn symlink(
        &self,
        parent: Ino,
        name: &[u8],
        target: &[u8],
        uid: u32,
        gid: u32,
    ) -> VfsResult<InodeAttr> {
        let _operation = self.try_mutating_operation_admission()?;
        self.symlink_committed(parent, name, target, uid, gid)
    }

    /// Create a symlink after a pending deferred create of `parent` commits.
    ///
    /// Same-mount callers observe an accepted `mkdir` immediately, so a
    /// symlink under a directory whose create is still queued waits for that
    /// create instead of failing with `ENOENT`. Later queued attribute updates
    /// of the parent do not delay the symlink.
    pub fn symlink_after_deferred_parent(
        &self,
        parent: Ino,
        name: &[u8],
        target: &[u8],
        uid: u32,
        gid: u32,
    ) -> VfsResult<InodeAttr> {
        self.run_sync_future(
            self.symlink_after_deferred_parent_inner(parent, name, target, uid, gid),
        )
    }

    pub(super) async fn symlink_after_deferred_parent_inner(
        &self,
        parent: Ino,
        name: &[u8],
        target: &[u8],
        uid: u32,
        gid: u32,
    ) -> VfsResult<InodeAttr> {
        // Fail fast on caller errors instead of waiting for the parent first.
        self.enforce_access(parent, AccessLevel::ReadWrite)?;
        validate_name(name)?;
        self.reject_reserved_entry_creation(parent, name)?;
        if self.is_retained_view_ino(parent) || self.is_trash_container_ino(parent)? {
            return Err(VfsError::OperationNotSupported);
        }
        self.wait_for_deferred_namespace_create(parent).await?;
        self.symlink_committed(parent, name, target, uid, gid)
    }

    fn symlink_committed(
        &self,
        parent: Ino,
        name: &[u8],
        target: &[u8],
        uid: u32,
        gid: u32,
    ) -> VfsResult<InodeAttr> {
        let namespace_mutations = self.namespace_mutations();
        self.enforce_access(parent, AccessLevel::ReadWrite)?;
        validate_name(name)?;
        self.reject_reserved_entry_creation(parent, name)?;
        if self.is_retained_view_ino(parent) || self.is_trash_container_ino(parent)? {
            return Err(VfsError::OperationNotSupported);
        }
        if self.should_ignore_regular_file_path(parent, name) {
            let attr =
                self.create_public_ignored_entry(parent, name, uid, gid, 0o777, FileType::Symlink);
            namespace_mutations.record_ignored_insertion(parent, std::iter::empty());
            return Ok(attr);
        }
        // `create_symlink` only checks committed dentries.
        self.reject_pending_deferred_entry(parent, name)?;
        if self.classify_new_entry(parent, name, false)?
            == crate::scratch_rules::ScratchClass::Scratch
        {
            let ino = self.reserve_namespace_ino()?;
            let attr = InodeAttr::new_symlink(ino, parent, uid, gid, target.len());
            if let Err(error) = self
                .sync_meta()
                .create_scratch_symlink(parent, name, target, &attr)
            {
                self.return_reserved_namespace_ino(ino);
                return Err(VfsError::Meta(error));
            }
            namespace_mutations.record_scratch_insertion(
                parent,
                name,
                attr.ino,
                std::iter::empty(),
            );
            return Ok(attr);
        }
        if self
            .sync_meta()
            .lookup_scratch_entry(parent, name)?
            .is_some()
        {
            return Err(VfsError::Meta(MetaError::EntryExists {
                parent,
                name: String::from_utf8_lossy(name).into_owned(),
            }));
        }
        let attr = self
            .sync_meta()
            .create_symlink(parent, name, target, uid, gid)?;
        namespace_mutations.record_insertion(parent, name, attr.ino, std::iter::empty());
        self.sync_meta().request_eager_flush();
        Ok(attr)
    }

    /// Read the symlink target bytes for `ino`.
    pub fn readlink(&self, ino: Ino) -> VfsResult<Vec<u8>> {
        self.reject_snapshot_root(ino)?;
        self.reject_private_store_ino(ino)?;
        self.enforce_access(ino, AccessLevel::ReadOnly)?;
        if self.is_synthesized_ignored_ino(ino) {
            let ignored = self.visible_ignored_entry_snapshot(ino)?;
            if ignored.attr.kind == FileType::Symlink {
                if let Some(source_ino) = self.retained_view_source_ino(&ignored)? {
                    return Ok(self.sync_meta().get_symlink_target(source_ino)?);
                }
                return Ok(Vec::new());
            }
            return Err(VfsError::Meta(MetaError::InodeNotFound(ino)));
        }
        if self.is_scratch_inode(ino)? {
            return Ok(self.sync_meta().get_scratch_symlink_target(ino)?);
        }
        Ok(self.sync_meta().get_symlink_target(ino)?)
    }

    /// Unlink the entry `name` from directory `parent`.
    pub fn unlink(&self, parent: Ino, name: &[u8]) -> VfsResult<()> {
        self.run_sync_future(self.unlink_inner(parent, name))
            .map(|_| ())
    }

    /// Unlink the entry `name` and return the removed inode attributes when
    /// the entry came from durable metadata.
    pub fn unlink_with_attr(&self, parent: Ino, name: &[u8]) -> VfsResult<Option<InodeAttr>> {
        self.run_sync_future(self.unlink_inner(parent, name))
    }

    pub(super) async fn unlink_inner(
        &self,
        parent: Ino,
        name: &[u8],
    ) -> VfsResult<Option<InodeAttr>> {
        if let Some(receipt) = self.trash_purge_receipt_for(parent, name)? {
            super::validate_component(name)?;
            if let Some(view_attr) = self.trash_child_attr(parent, name)?
                && view_attr.kind == FileType::Directory
            {
                return Err(VfsError::Meta(MetaError::IsADirectory(view_attr.ino)));
            }
            self.request_trash_view_purge(receipt)?;
            self.namespace_mutations()
                .record_removal(parent, name, std::iter::empty());
            return Ok(None);
        }
        self.reject_private_store_path(parent, name)?;
        let namespace_mutations = self.namespace_mutations();
        self.enforce_access(parent, AccessLevel::ReadWrite)?;
        super::validate_component(name)?;
        self.reject_runtime_stats_entry_mutation(parent, name)?;
        if let Some(projections) = self.projections() {
            projections.check_unlink(self, parent, name)?;
        }
        if parent >= super::FIRST_IGNORED_INO && self.trash_subtree_unlink(parent, name).await? {
            namespace_mutations.record_removal(parent, name, std::iter::empty());
            return Ok(None);
        }
        if (self.lookup_public_ignored_entry(parent, name).is_some()
            && self.unlink_ignored_entry(parent, name))
            || self.ignored_dir_attr(parent).is_some()
        {
            namespace_mutations.record_removal(parent, name, std::iter::empty());
            return Ok(None);
        }
        if parent >= super::FIRST_IGNORED_INO {
            return Err(Self::ignored_entry_not_found(parent, name));
        }

        let meta = self.sync_meta();
        // Serialize namespace mutations targeting one directory. macFUSE can
        // dispatch the child unlink callbacks concurrently with rmdir; keeping
        // the parent session visible lets rmdir wait for callbacks already
        // queued behind the metadata transaction.
        let parent_delete_session = self
            .state
            .file_session
            .enter_op(parent, FileSessionOperation::Delete)
            .await;
        if let Some(scratch_ino) = meta.lookup_scratch_entry(parent, name)? {
            let result = async {
                if self.handle_table.open_count(scratch_ino) == 0 {
                    self.wait_for_deferred_materialization_inflight(scratch_ino)
                        .await;
                }
                let delete_session = self
                    .state
                    .file_session
                    .enter_op(scratch_ino, FileSessionOperation::Delete)
                    .await;
                let inner_result = async {
                    let keep_open = self.handle_table.open_count(scratch_ino) > 0;
                    let (unlinked_attr, freed_objects) =
                        meta.unlink_scratch_entry(parent, name, keep_open)?;
                    if keep_open {
                        self.handle_table.mark_orphan(unlinked_attr.ino);
                    } else {
                        self.cleanup_scratch_inode_runtime_and_payloads(
                            unlinked_attr.ino,
                            freed_objects,
                        )
                        .await;
                    }
                    namespace_mutations.record_scratch_removal(parent, name, [unlinked_attr.ino]);
                    Ok(Some(unlinked_attr))
                }
                .await;
                drop(delete_session);
                self.state.file_session.gc_if_idle(scratch_ino);
                inner_result
            }
            .await;
            drop(parent_delete_session);
            self.state.file_session.gc_if_idle(parent);
            return result;
        }
        self.wait_for_deferred_namespace_entry(parent, name).await?;
        let initial_target = self.resolve_unlink_target(&meta, parent, name)?;
        let delete_session = self
            .state
            .file_session
            .enter_op(initial_target.ino, FileSessionOperation::Delete)
            .await;
        let result = async {
            let mut unlink_target = self.resolve_unlink_target(&meta, parent, name)?;
            self.enforce_no_known_foreign_hard_lock(unlink_target.ino)?;
            unlink_target.open_handles = self.handle_table.open_count(unlink_target.ino);
            let Some(unlinked_attr) = (if unlink_target.open_handles > 0 {
                self.unlink_with_open_handles(&meta, parent, name, unlink_target)?
            } else {
                self.unlink_without_open_handles(&meta, parent, name, unlink_target)
                    .await?
            }) else {
                return Ok(None);
            };

            namespace_mutations.record_removal(parent, name, [unlinked_attr.ino]);
            self.record_committed_link_change(
                unlinked_attr.ino,
                unlinked_attr.nlink,
                Some(unlinked_attr.ctime),
            );
            self.invalidate_attr_read_cache([unlinked_attr.ino]);
            if unlinked_attr.nlink > 0 {
                self.state.namespace.attr_read_cache.lock().put(
                    unlinked_attr.ino,
                    unlinked_attr.clone(),
                    ATTR_CACHE_TTL,
                    Instant::now(),
                );
            }
            // Keep ordinary namespace deletes local-first. The metadata
            // engine batches this remote-visible event through its normal
            // group-commit window; explicit barriers remain responsible for
            // callers that require immediate publication.
            Ok(Some(unlinked_attr))
        }
        .await;
        drop(delete_session);
        self.state.file_session.gc_if_idle(initial_target.ino);
        drop(parent_delete_session);
        self.state.file_session.gc_if_idle(parent);
        result
    }

    /// Remove an empty directory `name` from directory `parent`.
    pub fn rmdir(&self, parent: Ino, name: &[u8]) -> VfsResult<()> {
        self.run_sync_future(self.rmdir_inner(parent, name))
            .map(|_| ())
    }

    /// Remove a directory and return the attributes of the inode actually removed.
    pub fn rmdir_returning_removed(
        &self,
        parent: Ino,
        name: &[u8],
    ) -> VfsResult<Option<InodeAttr>> {
        self.run_sync_future(self.rmdir_inner(parent, name))
    }

    /// Retry a cleanup-triggered directory removal while child callbacks catch up.
    pub fn rmdir_for_cleanup(&self, parent: Ino, name: &[u8]) -> VfsResult<()> {
        self.run_sync_future(self.rmdir_for_cleanup_inner(parent, name))
    }

    async fn rmdir_for_cleanup_inner(&self, parent: Ino, name: &[u8]) -> VfsResult<()> {
        for attempt in 0..RMDIR_CLEANUP_RETRY_ATTEMPTS {
            match self.rmdir_inner(parent, name).await {
                Err(VfsError::Meta(MetaError::DirNotEmpty(_)))
                    if attempt + 1 < RMDIR_CLEANUP_RETRY_ATTEMPTS =>
                {
                    tokio::time::sleep(RMDIR_INFLIGHT_RETRY_DELAY).await;
                }
                result => return result.map(|_| ()),
            }
        }
        Err(VfsError::Other(
            "directory cleanup retry loop exhausted without a result".to_string(),
        ))
    }

    pub(super) async fn rmdir_inner(
        &self,
        parent: Ino,
        name: &[u8],
    ) -> VfsResult<Option<InodeAttr>> {
        let namespace_mutations = self.namespace_mutations();
        super::validate_component(name)?;
        self.reject_runtime_stats_entry_mutation(parent, name)?;
        if let Some(receipt) = self.trash_view_receipt_for(parent, name)? {
            let Some(view_attr) = self.trash_child_attr(parent, name)? else {
                return Err(Self::ignored_entry_not_found(parent, name));
            };
            if view_attr.kind != FileType::Directory {
                return Err(VfsError::Meta(MetaError::NotADirectory(view_attr.ino)));
            }
            if let Some((_, _, original_parent)) = self.retained_view_subtree_dir(view_attr.ino)? {
                self.enforce_public_access(original_parent, AccessLevel::ReadWrite)?;
            }
            if self
                .trash_subtree_listing(view_attr.ino)?
                .is_some_and(|entries| !entries.is_empty())
            {
                return Err(VfsError::Meta(MetaError::DirNotEmpty(view_attr.ino)));
            }
            self.request_trash_view_purge(receipt)?;
            namespace_mutations.record_removal(parent, name, std::iter::empty());
            return Ok(None);
        }
        if matches!(
            self.trash_container_role(parent)?,
            Some(super::retained_views::TrashContainerRole::LinuxRoot(_))
        ) && (name == b"files" || name == b"info" || name == b"expunged")
        {
            return Err(VfsError::OperationNotSupported);
        }
        if matches!(
            self.trash_container_role(parent)?,
            Some(super::retained_views::TrashContainerRole::MacOsRoot(_))
        ) && matches!(
            self.native_trash_profile(),
            super::NativeTrashProfile::MacOs { uid } if name == uid.to_string().as_bytes()
        ) {
            return Err(VfsError::OperationNotSupported);
        }
        self.enforce_access(parent, AccessLevel::ReadWrite)?;
        if let Some(projections) = self.projections() {
            projections.check_rmdir(self, parent, name)?;
        }
        if parent >= super::FIRST_IGNORED_INO && self.trash_subtree_rmdir(parent, name).await? {
            namespace_mutations.record_removal(parent, name, std::iter::empty());
            return Ok(None);
        }
        if (self.lookup_public_ignored_entry(parent, name).is_some()
            && self.unlink_ignored_subtree(parent, name))
            || self.ignored_dir_attr(parent).is_some()
        {
            namespace_mutations.record_removal(parent, name, std::iter::empty());
            return Ok(None);
        }
        if parent >= super::FIRST_IGNORED_INO {
            return Err(Self::ignored_entry_not_found(parent, name));
        }
        // Serialize directory removal with child namespace mutations. A
        // nested rmdir holds this parent gate while it waits for its own
        // children, so an outer rmdir can observe and wait for that work.
        let parent_cleanup = self.file_session_cleanup(parent);
        let parent_delete_session = self
            .state
            .file_session
            .enter_op(parent, FileSessionOperation::Delete)
            .await;
        let _parent_delete_session = parent_cleanup.with_permit(parent_delete_session);
        let meta = self.sync_meta();
        if let Some(scratch_ino) = meta.lookup_scratch_entry(parent, name)? {
            let target_cleanup = self.file_session_cleanup(scratch_ino);
            let target_namespace_read = self
                .state
                .file_session
                .enter_op(scratch_ino, FileSessionOperation::Read)
                .await;
            let _target_namespace_read = target_cleanup.with_permit(target_namespace_read);
            let removed_attr = meta.rmdir_scratch_entry(parent, name)?;
            namespace_mutations.record_scratch_removal(parent, name, [removed_attr.ino]);
            self.prune_over_limit_directories(|ino| ino == removed_attr.ino);
            self.state
                .namespace
                .dirty_attrs
                .lock()
                .remove(&removed_attr.ino);
            self.bump_directory_generation(removed_attr.ino);
            return Ok(Some(removed_attr));
        }
        let mut retry_attempts: u16 = 0;
        let mut settle_attempts: u16 = 0;
        let mut rechecked_after_skipped_heal = false;
        let mut last_target_ino = None;
        let (removed_ino, removed_attr) = loop {
            self.wait_for_deferred_namespace_entry(parent, name).await?;
            let target = meta.lookup(parent, name)?;
            let target_ino = target.ino;
            if target.kind == FileType::Directory {
                self.enforce_access(target_ino, AccessLevel::ReadWrite)?;
            }
            if last_target_ino != Some(target_ino) {
                retry_attempts = 0;
                settle_attempts = 0;
                rechecked_after_skipped_heal = false;
                last_target_ino = Some(target_ino);
            }
            if self.has_deferred_namespace_children(target_ino)
                || meta.has_scratch_children(target_ino)?
            {
                return Err(VfsError::Meta(MetaError::DirNotEmpty(target_ino)));
            }
            let rmdir_result = {
                // A child unlink/rmdir takes the target directory's Delete
                // gate. Hold its fair Read barrier across the emptiness
                // transaction so an already queued child mutation cannot
                // slip between the in-flight check and meta.rmdir.
                let target_cleanup = self.file_session_cleanup(target_ino);
                let target_namespace_read = self
                    .state
                    .file_session
                    .enter_op(target_ino, FileSessionOperation::Read)
                    .await;
                let _target_namespace_read = target_cleanup.with_permit(target_namespace_read);
                // Revalidate projection ancestry at the commit boundary in case a
                // competing rename moved an excluded parent back into the live tree.
                let _rename_guard = if let Some(projections) = self.projections() {
                    let guard = self.byos.rename_commit.lock();
                    projections.check_rmdir(self, parent, name)?;
                    Some(guard)
                } else {
                    None
                };
                // Check the binding in the transaction: rename and foreign apply
                // do not take the parent Delete gate.
                meta.rmdir_returning_removed(parent, name, Some(target_ino))
            };
            match rmdir_result {
                Ok(Some(removed)) => break removed,
                Ok(None) => continue,
                Err(MetaError::EntryNotFound { .. })
                    if self.deferred_namespace_lookup(parent, name).is_some() =>
                {
                    continue;
                }
                Err(err @ MetaError::DirNotEmpty(dir_ino)) => {
                    if meta.has_scratch_children(dir_ino)? {
                        return Err(VfsError::Meta(err));
                    }
                    let (healed, child_delete_inos, observed_missing_child) =
                        self.heal_dangling_directory_children(dir_ino)?;
                    if healed > 0 {
                        debug!(ino = dir_ino, healed, "rmdir healed dangling children");
                        continue;
                    }
                    if let Some(delete_ino) = child_delete_inos.into_iter().next().or_else(|| {
                        self.state
                            .file_session
                            .has_delete_inflight(dir_ino)
                            .then_some(dir_ino)
                    }) {
                        retry_attempts = retry_attempts.saturating_add(1);
                        let _delete_wait_cleanup = self.file_session_cleanup(delete_ino);
                        self.state
                            .file_session
                            .wait_for_delete_inflight(delete_ino)
                            .await;
                        continue;
                    } else {
                        // A skipped heal may mean the child already vanished.
                        // Recheck once without waiting; repeated heal failures
                        // must not consume the in-flight delete settle window.
                        if retry_attempts == 0
                            && observed_missing_child
                            && !rechecked_after_skipped_heal
                        {
                            rechecked_after_skipped_heal = true;
                            continue;
                        }
                        // A child delete can finish between the failed
                        // rmdir transaction and this check. Give the local
                        // metadata view a short settling window before
                        // returning ENOTEMPTY; a first, ordinary rmdir with
                        // no observed child mutation remains immediate.
                        if retry_attempts == 0 || settle_attempts >= RMDIR_SETTLE_RETRY_ATTEMPTS {
                            return Err(VfsError::Meta(err));
                        }
                        settle_attempts += 1;
                    }
                    debug!(
                        ino = dir_ino,
                        retry_attempt = retry_attempts,
                        settle_attempt = settle_attempts,
                        "rmdir waiting for in-flight child delete"
                    );
                    tokio::time::sleep(RMDIR_INFLIGHT_RETRY_DELAY).await;
                }
                Err(err) => return Err(VfsError::Meta(err)),
            }
        };
        // Retire the removed directory's cached attributes with the parent's,
        // as rename does for a displaced inode; the metadata inode is gone.
        namespace_mutations.record_removal(parent, name, [removed_ino]);
        // The target ACL check can cache write access to the now-removed parent.
        self.bump_acl_namespace_epoch();
        self.record_committed_link_change(removed_ino, 0, None);
        let removed_dirty_attr = self.state.namespace.dirty_attrs.lock().remove(&removed_ino);
        let removed_attr = self
            .deferred_namespace_attr(removed_ino)
            .or(removed_dirty_attr)
            .or(removed_attr);
        self.bump_directory_generation(removed_ino);
        // Directory removals follow the same local-first group-commit path as
        // child unlinks instead of waking PostgreSQL once per entry.
        Ok(removed_attr)
    }

    /// Atomically rename an entry, optionally replacing an existing destination.
    ///
    /// When replacement is disabled, a destination collision leaves both entries
    /// unchanged. Filtered-entry renames are unsupported in this mode because they
    /// do not share the metadata transaction. A rename into the trash with the
    /// period at zero deletes the source directly, and refuses only an existing
    /// trash name.
    pub fn rename(
        &self,
        parent: Ino,
        name: &[u8],
        new_parent: Ino,
        new_name: &[u8],
        replace_if_exists: bool,
    ) -> VfsResult<()> {
        self.run_sync_future(self.rename_inner(
            parent,
            name,
            new_parent,
            new_name,
            replace_if_exists,
        ))
    }

    pub(super) fn reject_nontransactional_no_replace(
        &self,
        parent: Ino,
        name: &[u8],
    ) -> VfsResult<()> {
        // This path never mutates regular metadata, though hidden generated cache
        // entries are pruned by `lookup_public_ignored_entry` so they do not
        // appear as existing targets.
        let exists = if self.lookup_public_ignored_entry(parent, name).is_some() {
            true
        } else if self.ignored_dir_attr(parent).is_some() {
            false
        } else {
            match self.sync_meta().lookup(parent, name) {
                Ok(_) => true,
                Err(MetaError::EntryNotFound { .. }) => false,
                Err(error) => return Err(error.into()),
            }
        };
        if exists {
            return Err(MetaError::EntryExists {
                parent,
                name: String::from_utf8_lossy(name).into_owned(),
            }
            .into());
        }
        Err(VfsError::OperationNotSupported)
    }

    async fn delete_source_tree_and_invalidate_trash_target(
        &self,
        namespace_mutations: &super::namespace::NamespaceMutationOps<'_>,
        parent: Ino,
        name: &[u8],
        new_parent: Ino,
        new_name: &[u8],
        attr: InodeAttr,
    ) -> VfsResult<()> {
        info!(
            parent,
            name = %String::from_utf8_lossy(name),
            source_ino = attr.ino,
            new_parent,
            new_name = %String::from_utf8_lossy(new_name),
            source_kind = ?attr.kind,
            "VFS trash rename is destructive and non-atomic; deleting source tree instead of preserving a trash entry"
        );
        if let Some(projections) = self.projections() {
            let _guard = self.byos.rename_commit.lock();
            projections.check_rename(self, parent, name, new_parent, new_name)?;
        }
        let mut stack = vec![(parent, name.to_vec(), attr.ino, attr.kind, false)];
        while let Some((current_parent, current_name, current_ino, current_kind, visited)) =
            stack.pop()
        {
            if current_kind != FileType::Directory {
                self.unlink_inner(current_parent, &current_name).await?;
                continue;
            }

            if visited {
                self.rmdir_inner(current_parent, &current_name).await?;
                continue;
            }

            stack.push((
                current_parent,
                current_name.clone(),
                current_ino,
                current_kind,
                true,
            ));
            // Committed readdir cannot list a child whose create is still queued.
            self.wait_for_deferred_namespace_children(current_ino).await;
            let children = if let Some(projections) = self.projections() {
                let _guard = self.byos.rename_commit.lock();
                projections.check_rmdir(self, current_parent, &current_name)?;
                self.sync_meta().readdir(current_ino)?
            } else {
                self.sync_meta().readdir(current_ino)?
            };
            for entry in children {
                stack.push((current_ino, entry.name, entry.ino, entry.kind, false));
            }
        }
        self.cleanup_posix_draft_trashinfo(new_parent, new_name);
        namespace_mutations.record_absent_target(new_parent, new_name);
        info!(
            parent,
            name = %String::from_utf8_lossy(name),
            source_ino = attr.ino,
            new_parent,
            new_name = %String::from_utf8_lossy(new_name),
            "VFS trash rename destructive delete completed"
        );
        Ok(())
    }

    pub(super) async fn rename_inner(
        &self,
        parent: Ino,
        name: &[u8],
        new_parent: Ino,
        new_name: &[u8],
        replace_if_exists: bool,
    ) -> VfsResult<()> {
        let rename_started = Instant::now();
        let name_display = String::from_utf8_lossy(name);
        let new_name_display = String::from_utf8_lossy(new_name);
        debug!(
            parent,
            name = %name_display,
            new_parent,
            new_name = %new_name_display,
            "VFS rename started"
        );
        let namespace_mutations = self.namespace_mutations();
        let meta = self.sync_meta();
        super::validate_component(name)?;
        let target_is_ignored_trash_root = new_parent == super::ROOT_INO
            && super::is_probable_trash_component(new_name)
            && self
                .ignored_entry_lookup(new_parent, new_name)
                .is_some_and(|entry| entry.view.is_none());
        if let Some(receipt) = self.trash_view_receipt_for(parent, name)? {
            self.reject_private_store_path(new_parent, new_name)?;
            self.enforce_access(new_parent, AccessLevel::ReadWrite)?;
            validate_name(new_name)?;
            // GVFS delete/Empty Trash: `files/<entry>` -> `.Trash-<uid>/expunged/<n>`.
            if matches!(
                self.trash_container_role(new_parent)?,
                Some(super::retained_views::TrashContainerRole::LinuxExpunged(_))
            ) {
                self.request_trash_view_purge(receipt)?;
                // One admitted record: source and `expunged/<n>` both cached absent.
                namespace_mutations.record_ignored_rename(
                    parent,
                    name,
                    new_parent,
                    Some(new_name),
                    std::iter::empty(),
                );
                return Ok(());
            }
            if target_is_ignored_trash_root
                || self.is_retained_view_ino(new_parent)
                || self.is_trash_container_ino(new_parent)?
            {
                return Err(VfsError::OperationNotSupported);
            }
            return self
                .restore_trash_view_entry(receipt, new_parent, new_name)
                .await;
        }
        // A retried GVFS expunge of an already purged entry is ENOENT, not ENOTSUP.
        if matches!(
            self.trash_container_role(new_parent)?,
            Some(super::retained_views::TrashContainerRole::LinuxExpunged(_))
        ) {
            self.lookup(parent, name)?;
        }
        self.enforce_access(parent, AccessLevel::ReadWrite)?;
        self.enforce_access(new_parent, AccessLevel::ReadWrite)?;
        self.reject_private_store_path(parent, name)?;
        self.reject_private_store_path(new_parent, new_name)?;
        if parent == new_parent && name == new_name {
            debug!(
                parent,
                name = %name_display,
                new_parent,
                new_name = %new_name_display,
                elapsed_ms = rename_started.elapsed().as_millis(),
                "VFS rename skipped identical source and target"
            );
            return Ok(());
        }
        validate_name(new_name)?;
        self.reject_runtime_stats_entry_mutation(parent, name)?;
        self.reject_runtime_stats_entry_mutation(new_parent, new_name)?;
        if let Some(projections) = self.projections() {
            projections.check_rename(self, parent, name, new_parent, new_name)?;
        }
        let source_ignored = self.lookup_public_ignored_entry(parent, name);
        let local_sidecar_rename = parent == new_parent
            && self.is_trash_sidecar_draft(parent, name)
            && self.is_trash_sidecar_draft(new_parent, new_name)
            && source_ignored
                .as_ref()
                .is_some_and(|entry| entry.view.is_none());
        if local_sidecar_rename && self.is_active_retained_sidecar_name(new_parent, new_name)? {
            return Err(VfsError::Meta(MetaError::EntryExists {
                parent: new_parent,
                name: String::from_utf8_lossy(new_name).into_owned(),
            }));
        }
        if self.is_retained_view_ino(parent)
            || self.is_retained_view_ino(new_parent)
            || (!local_sidecar_rename
                && (self.is_trash_non_target_container_ino(parent)?
                    || self.is_trash_non_target_container_ino(new_parent)?))
        {
            return Err(VfsError::OperationNotSupported);
        }
        if source_ignored
            .as_ref()
            .is_some_and(|ignored| ignored.view.is_some())
        {
            return Err(VfsError::OperationNotSupported);
        }
        if parent >= super::FIRST_IGNORED_INO && source_ignored.is_none() {
            return Err(Self::ignored_entry_not_found(parent, name));
        }
        // Metadata rename only knows committed inodes: settle a pending create
        // of the target parent, as `link` and `symlink` do. A pending source
        // entry is settled below, and its parent commits before it.
        self.wait_for_deferred_namespace_create(new_parent).await?;
        let target_is_ignored = target_is_ignored_trash_root
            || self.should_ignore_regular_file_path(new_parent, new_name);
        let target_is_ignored_trash = self.ignored_dir_attr(new_parent).is_some()
            && self.ignored_directory_has_probable_trash_ancestor(new_parent);
        if source_ignored.is_none()
            && let Some(src_scratch_ino) = meta.lookup_scratch_entry(parent, name)?
        {
            if target_is_ignored_trash_root
                || (target_is_ignored && self.should_ignore_directory_path(new_parent, new_name))
            {
                return Err(VfsError::OperationNotSupported);
            }
            if target_is_ignored {
                return Err(VfsError::CrossDevice);
            }
            let src_attr = meta.get_scratch_attr(src_scratch_ino)?;
            if src_attr.kind == FileType::Directory
                && self.is_scratch_descendant_of(new_parent, src_scratch_ino)?
            {
                return Err(VfsError::InvalidName(
                    "cannot move a scratch directory into its own descendant".to_string(),
                ));
            }
            let dst_class = self.classify_new_entry(
                new_parent,
                new_name,
                src_attr.kind == FileType::Directory,
            )?;
            if dst_class != crate::scratch_rules::ScratchClass::Scratch {
                return self
                    .promote_scratch_rename(
                        (parent, name),
                        (new_parent, new_name),
                        src_attr,
                        replace_if_exists,
                    )
                    .await;
            }
            self.wait_for_deferred_namespace_entry(new_parent, new_name)
                .await?;
            if meta.lookup(new_parent, new_name).is_ok() {
                if !replace_if_exists {
                    return Err(VfsError::Meta(MetaError::EntryExists {
                        parent: new_parent,
                        name: String::from_utf8_lossy(new_name).into_owned(),
                    }));
                }
                // Replacing a tracked entry with a scratch entry crosses classes.
                return Err(VfsError::CrossDevice);
            }
            let displaced_scratch_dst = meta
                .lookup_scratch_entry(new_parent, new_name)?
                .filter(|dst_ino| *dst_ino != src_scratch_ino);
            if let Some(dst_ino) = displaced_scratch_dst
                && self.handle_table.open_count(dst_ino) == 0
            {
                self.wait_for_deferred_materialization_inflight(dst_ino)
                    .await;
            }
            // Same as scratch unlink: the Delete session orders the open-count
            // check against concurrent opens of the displaced inode.
            let _displaced_delete_session = match displaced_scratch_dst {
                Some(dst_ino) => Some(
                    self.state
                        .file_session
                        .enter_op(dst_ino, FileSessionOperation::Delete)
                        .await,
                ),
                None => None,
            };
            let keep_displaced_open = displaced_scratch_dst
                .is_some_and(|dst_ino| self.handle_table.open_count(dst_ino) > 0);
            let rename_guard = if let Some(projections) = self.projections() {
                let guard = self.byos.rename_commit.lock();
                projections.check_rename(self, parent, name, new_parent, new_name)?;
                Some(guard)
            } else {
                None
            };
            let rename_result = meta.rename_scratch_entry(
                parent,
                name,
                new_parent,
                new_name,
                replace_if_exists,
                keep_displaced_open,
            )?;
            if rename_result.namespace_changed {
                namespace_mutations.record_scratch_rename(
                    parent,
                    name,
                    new_parent,
                    new_name,
                    rename_result.moved_ino,
                );
            }
            drop(rename_guard);
            if rename_result.namespace_changed {
                self.bump_acl_namespace_epoch();
                if let Some(displaced) = &rename_result.displaced {
                    self.finish_scratch_displacement(
                        displaced,
                        keep_displaced_open,
                        rename_result.removed_object_ids,
                    )
                    .await;
                }
            }
            return Ok(());
        }
        let prevalidated_source_entry = if !replace_if_exists && source_ignored.is_none() {
            self.wait_for_deferred_namespace_entry(parent, name).await?;
            let source_entry = meta.lookup(parent, name)?;
            self.wait_for_deferred_namespace_entry(new_parent, new_name)
                .await?;
            Some(source_entry)
        } else {
            None
        };
        let target_is_trash =
            if !replace_if_exists && source_ignored.is_none() && !target_is_ignored {
                if self.is_posix_trash_move_target_dir(new_parent)? {
                    true
                } else {
                    self.directory_has_probable_trash_ancestor(new_parent)?
                }
            } else {
                false
            };
        if !replace_if_exists && (source_ignored.is_some() || target_is_ignored) {
            return self.reject_nontransactional_no_replace(new_parent, new_name);
        }
        if target_is_ignored_trash_root
            || (source_ignored.is_none()
                && target_is_ignored
                && !target_is_ignored_trash
                && self.should_ignore_directory_path(new_parent, new_name))
        {
            if source_ignored.is_none() {
                self.lookup(parent, name)?;
            }
            return Err(VfsError::OperationNotSupported);
        }
        if let Some(source) = source_ignored {
            // Discard entries hold no bytes, so trashing one is a delete; any
            // other move into the ordinary namespace would drop its subtree.
            if !target_is_ignored
                && (self.should_ignore_directory_path(parent, name)
                    || (parent == super::ROOT_INO && super::is_probable_trash_component(name)))
                && !self.is_posix_trash_move_target_dir(new_parent)?
                && !self.directory_has_probable_trash_ancestor(new_parent)?
            {
                return Err(VfsError::OperationNotSupported);
            }
            if target_is_ignored && !target_is_ignored_trash {
                self.create_public_ignored_entry(
                    new_parent,
                    new_name,
                    source.attr.uid,
                    source.attr.gid,
                    source.attr.mode,
                    source.attr.kind,
                );
            }
            self.unlink_ignored_subtree(parent, name);
            self.bump_acl_namespace_epoch();
            namespace_mutations.record_ignored_rename(
                parent,
                name,
                new_parent,
                target_is_ignored_trash.then_some(new_name),
                std::iter::empty(),
            );
            debug!(
                parent,
                name = %name_display,
                new_parent,
                new_name = %new_name_display,
                elapsed_ms = rename_started.elapsed().as_millis(),
                "VFS rename completed for ignored source"
            );
            return Ok(());
        }
        if target_is_ignored {
            let source_entry = meta.lookup(parent, name)?;
            debug!(
                parent,
                name = %name_display,
                source_ino = source_entry.ino,
                new_parent,
                new_name = %new_name_display,
                elapsed_ms = rename_started.elapsed().as_millis(),
                "VFS rename target is ignored; unlinking source"
            );
            let source_attr = meta.get_attr(source_entry.ino)?;
            if source_attr.kind == FileType::Directory {
                self.enforce_access(source_entry.ino, AccessLevel::ReadWrite)?;
            }
            self.enforce_no_known_foreign_hard_lock(source_entry.ino)?;
            if target_is_ignored_trash {
                return self
                    .delete_source_tree_and_invalidate_trash_target(
                        &namespace_mutations,
                        parent,
                        name,
                        new_parent,
                        new_name,
                        source_attr,
                    )
                    .await;
            }
            self.bump_namespace_for_parents([new_parent]);
            let result = self.unlink_inner(parent, name).await;
            match &result {
                Ok(_) => debug!(
                    parent,
                    name = %name_display,
                    source_ino = source_entry.ino,
                    new_parent,
                    new_name = %new_name_display,
                    elapsed_ms = rename_started.elapsed().as_millis(),
                    "VFS rename completed via ignored target unlink"
                ),
                Err(err) => warn!(
                    parent,
                    name = %name_display,
                    source_ino = source_entry.ino,
                    new_parent,
                    new_name = %new_name_display,
                    elapsed_ms = rename_started.elapsed().as_millis(),
                    error = %err,
                    "VFS rename failed during ignored target unlink"
                ),
            }
            return result.map(|_| ());
        }
        debug!(
            parent,
            name = %name_display,
            new_parent,
            new_name = %new_name_display,
            elapsed_ms = rename_started.elapsed().as_millis(),
            "VFS rename looking up source"
        );
        let source_entry = if let Some(source_entry) = prevalidated_source_entry {
            source_entry
        } else {
            self.wait_for_deferred_namespace_entry(parent, name).await?;
            self.wait_for_deferred_namespace_entry(new_parent, new_name)
                .await?;
            meta.lookup(parent, name)?
        };
        debug!(
            parent,
            name = %name_display,
            source_ino = source_entry.ino,
            new_parent,
            new_name = %new_name_display,
            elapsed_ms = rename_started.elapsed().as_millis(),
            "VFS rename checking source lock"
        );
        self.enforce_no_known_foreign_hard_lock(source_entry.ino)?;
        let source_attr = meta.get_attr(source_entry.ino)?;
        if source_attr.kind == FileType::Directory {
            self.enforce_access(source_entry.ino, AccessLevel::ReadWrite)?;
        }
        if self.is_scratch_inode(new_parent)? {
            return self
                .demote_tracked_rename(
                    (parent, name),
                    (new_parent, new_name),
                    source_attr,
                    replace_if_exists,
                )
                .await;
        }
        if meta.lookup_scratch_entry(new_parent, new_name)?.is_some() {
            if !replace_if_exists {
                return Err(VfsError::Meta(MetaError::EntryExists {
                    parent: new_parent,
                    name: String::from_utf8_lossy(new_name).into_owned(),
                }));
            }
            // Replacing a scratch entry with a tracked one crosses classes and
            // cannot commit in one transaction until promote/demote land.
            return Err(VfsError::CrossDevice);
        }
        let target_is_trash = target_is_trash
            || (replace_if_exists
                && (self.is_posix_trash_move_target_dir(new_parent)?
                    || self.directory_has_probable_trash_ancestor(new_parent)?));
        if target_is_trash {
            let retain = self.trash_retention_enabled()?;
            // The retained view walks committed metadata. Drain the current
            // cutoff once to include pending descendants at every depth.
            if retain && source_attr.kind == FileType::Directory && self.has_pending_creates() {
                self.drain_deferred_namespace_metadata_for_barrier().await?;
                if meta.lookup(parent, name)?.ino != source_entry.ino {
                    return Err(MetaError::TargetChanged.into());
                }
            }
            if let Some(projections) = self.projections() {
                let _guard = self.byos.rename_commit.lock();
                projections.check_rename(self, parent, name, new_parent, new_name)?;
            }
            // A projected name can still exist after retention is disabled. Check
            // the visible namespace before either retaining or deleting the source.
            if !replace_if_exists {
                match self.lookup(new_parent, new_name) {
                    Ok(_) => {
                        return Err(MetaError::EntryExists {
                            parent: new_parent,
                            name: new_name_display.into_owned(),
                        }
                        .into());
                    }
                    Err(VfsError::Meta(MetaError::EntryNotFound { .. })) => {}
                    Err(error) => return Err(error),
                }
            }
            if retain {
                return self.retain_entry_into_trash(
                    &namespace_mutations,
                    parent,
                    name,
                    new_parent,
                    new_name,
                );
            }
            debug!(
                parent,
                name = %name_display,
                source_ino = source_entry.ino,
                new_parent,
                new_name = %new_name_display,
                elapsed_ms = rename_started.elapsed().as_millis(),
                "VFS rename into trash-like directory completed via delete"
            );
            return self
                .delete_source_tree_and_invalidate_trash_target(
                    &namespace_mutations,
                    parent,
                    name,
                    new_parent,
                    new_name,
                    source_attr,
                )
                .await;
        }
        let displaced = if replace_if_exists {
            match meta.lookup(new_parent, new_name) {
                Ok(entry) if entry.ino != source_entry.ino => Some(entry),
                Ok(_) | Err(MetaError::EntryNotFound { .. }) => None,
                Err(error) => return Err(error.into()),
            }
        } else {
            None
        };
        if let Some(target_entry) = displaced {
            if target_entry.kind == FileType::Directory {
                self.enforce_access(target_entry.ino, AccessLevel::ReadWrite)?;
            }
            debug!(
                parent,
                name = %name_display,
                source_ino = source_entry.ino,
                new_parent,
                new_name = %new_name_display,
                target_ino = target_entry.ino,
                elapsed_ms = rename_started.elapsed().as_millis(),
                "VFS rename checking displaced target lock"
            );
            self.enforce_no_known_foreign_hard_lock(target_entry.ino)?;
            if self.has_deferred_namespace_children(target_entry.ino) {
                return Err(VfsError::Meta(MetaError::DirNotEmpty(target_entry.ino)));
            }
        }
        debug!(
            parent,
            name = %name_display,
            source_ino = source_entry.ino,
            new_parent,
            new_name = %new_name_display,
            elapsed_ms = rename_started.elapsed().as_millis(),
            "VFS rename calling metadata rename_atomic"
        );
        // Keep cached bytes resident across the commit and the rule pin handoff.
        let rule_payloads = if source_attr.kind == FileType::RegularFile
            && studiofs_meta::fold_dentry_name(new_name).as_ref() == crate::scratch_rules::RULE_FILE
        {
            // Retention is best effort; it must not fail the rename itself.
            let objects = meta
                .get_regular_file_graph_object_usage(source_entry.ino)
                .unwrap_or_else(|error| {
                    warn!(ino = source_entry.ino, error = %error, "could not pin ignore rule payload");
                    Vec::new()
                });
            Some(super::io_ops::PayloadPins::new(
                self.local_payload_backend.as_ref(),
                objects.into_iter().map(|(id, _)| id).collect(),
            ))
        } else {
            None
        };
        // Deferred creates can settle after a competing rename moved an ancestor.
        // With projections, serialize the final check through local commit and
        // path-cache invalidation. Even an unrelated directory can become an
        // ancestor, so both competing tracked renames must participate.
        let rename_guard = if let Some(projections) = self.projections() {
            let guard = self.byos.rename_commit.lock();
            projections.check_rename(self, parent, name, new_parent, new_name)?;
            Some(guard)
        } else {
            None
        };
        let rename_result =
            meta.rename_atomic(parent, name, new_parent, new_name, replace_if_exists, true)?;
        if !rename_result.namespace_changed {
            return Ok(());
        }
        debug!(
            parent,
            name = %name_display,
            source_ino = source_entry.ino,
            new_parent,
            new_name = %new_name_display,
            moved_ino = rename_result.moved_ino,
            displaced_ino = ?rename_result.displaced.as_ref().map(|attr| attr.ino),
            elapsed_ms = rename_started.elapsed().as_millis(),
            "VFS rename metadata rename_atomic returned"
        );
        namespace_mutations.record_rename(
            parent,
            name,
            new_parent,
            new_name,
            rename_result.moved_ino,
        );
        drop(rename_guard);
        drop(rule_payloads);
        self.bump_acl_namespace_epoch();

        self.finish_rename_displacement(&meta, rename_result.displaced.as_ref())
            .await?;

        meta.request_eager_flush();
        debug!(
            parent,
            name = %name_display,
            new_parent,
            new_name = %new_name_display,
            moved_ino = rename_result.moved_ino,
            displaced_ino = ?rename_result.displaced.as_ref().map(|attr| attr.ino),
            elapsed_ms = rename_started.elapsed().as_millis(),
            "VFS rename completed"
        );
        Ok(())
    }

    async fn finish_rename_displacement(
        &self,
        meta: &std::sync::Arc<dyn super::VfsMeta>,
        displaced: Option<&InodeAttr>,
    ) -> VfsResult<()> {
        if let Some(attr) = displaced {
            let ino = attr.ino;
            self.record_committed_link_change(ino, attr.nlink, Some(attr.ctime));
            self.invalidate_attr_read_cache([ino]);
            if attr.nlink == 0 {
                self.retire_os_cache_inode(ino);
                self.mark_inode_deleted_for_uploads(ino);
                if attr.kind == FileType::Directory {
                    self.cleanup_deleted_inode_storage_deferred_cache_eviction(
                        meta,
                        ino,
                        0,
                        "rename overwrite",
                        Vec::new(),
                    )?;
                } else if !self.handle_table.mark_orphan_if_open(ino) {
                    // A last close may already be draining writer state; share its gate.
                    self.wait_for_deferred_materialization_inflight(ino).await;
                    let session = self
                        .state
                        .file_session
                        .enter_op(ino, FileSessionOperation::Release)
                        .await;
                    if let Some(cleanup) = self.collect_orphan_deleted_inode_cleanup(ino).await? {
                        // Atomic-save renames must not wait for local payload eviction.
                        self.finalize_deleted_inode_runtime_cleanup_deferred_cache_eviction(
                            ino,
                            cleanup.removed_ids,
                        );
                    }
                    drop(session);
                    self.state.file_session.gc_if_idle(ino);
                }
            }
            if attr.kind == FileType::Directory {
                self.bump_directory_generation(ino);
                self.dentry_cache_invalidate_parent(ino);
            }
        }

        Ok(())
    }

    async fn demote_tracked_rename(
        &self,
        source: (Ino, &[u8]),
        target: (Ino, &[u8]),
        source_attr: InodeAttr,
        replace: bool,
    ) -> VfsResult<()> {
        let meta = self.sync_meta();
        let existing = meta.lookup_scratch_entry(target.0, target.1)?;
        if existing.is_some() && !replace {
            return Err(MetaError::EntryExists {
                parent: target.0,
                name: String::from_utf8_lossy(target.1).into_owned(),
            }
            .into());
        }
        if let Some(projections) = self.projections() {
            let _guard = self.byos.rename_commit.lock();
            projections.check_rename(self, source.0, source.1, target.0, target.1)?;
        }
        let mut plan = studiofs_meta::engine::ScratchDemotion {
            source: source_attr.ino,
            displaced: existing.map(|ino| (ino, self.handle_table.open_count(ino) > 0)),
            ..Default::default()
        };
        let mut pending = vec![source_attr];
        let mut files = Vec::new();
        let mut count = 0;
        while let Some(attr) = pending.pop() {
            count += 1;
            if count + pending.len() > self.scratch_promote_entry_limit {
                return Err(VfsError::CrossDevice);
            }
            if self.is_scratch_inode(attr.ino)? {
                if attr.kind == FileType::Directory {
                    pending.extend(
                        meta.readdir_scratch(attr.ino)?
                            .into_iter()
                            .map(|(_, attr)| attr),
                    );
                }
                continue;
            }
            if !plan.frozen.insert(attr.ino)
                || (attr.kind != FileType::Directory && attr.nlink != 1)
            {
                return Err(VfsError::CrossDevice);
            }
            self.enforce_no_known_foreign_hard_lock(attr.ino)?;
            match attr.kind {
                FileType::Directory => {
                    self.wait_for_deferred_namespace_children(attr.ino).await;
                    for entry in meta.readdir(attr.ino)? {
                        pending.push(meta.get_attr(entry.ino)?);
                    }
                    pending.extend(
                        meta.readdir_scratch(attr.ino)?
                            .into_iter()
                            .map(|(_, attr)| attr),
                    );
                }
                FileType::RegularFile => files.push(attr.ino),
                FileType::Symlink => {}
            }
        }
        files.sort_unstable();
        for &ino in &files {
            self.wait_for_deferred_release_inflight(ino).await;
            self.wait_for_deferred_materialization_inflight(ino).await;
        }

        // Outermost lock: serializes these multi-permit sessions with retained restore.
        let restore_gate = self.retained_restore_gate.lock().await;
        let mut sessions = Vec::with_capacity(files.len());
        let mut objects = BTreeMap::<u64, u64>::new();
        for ino in files {
            sessions.push(
                self.file_session_cleanup(ino).with_permit(
                    self.state
                        .file_session
                        .enter_op(ino, FileSessionOperation::Restore)
                        .await,
                ),
            );
            self.flush_retained_source_ordered(ino).await?;
            let attr = meta.get_attr(ino)?;
            let spans = meta.lookup_regular_file_stored_slices(ino, 0, attr.size)?;
            for payload in spans.iter().filter_map(|span| span.payload) {
                let end = u64::from(payload.offset) + u64::from(payload.length);
                let required = objects.entry(payload.object_id).or_default();
                *required = (*required).max(end);
            }
            plan.files.insert(ino, (attr.size, spans));
        }

        let mut copied = Vec::new();
        let namespace_mutations = self.namespace_mutations();
        let staged: VfsResult<()> = async {
            if !objects.is_empty() {
                let count = u32::try_from(objects.len()).map_err(|_| VfsError::CrossDevice)?;
                let ids = meta.next_object_ids(count)?;
                meta.sync_local_metadata()?;
                for ((old, required), new) in objects.into_iter().zip(ids) {
                    let data = self
                        .payload_store_get_async(old)
                        .await?
                        .or_else(|| self.cached_store.get_staged_for_upload(old))
                        .filter(|data| data.len() as u64 >= required)
                        .ok_or(VfsError::CrossDevice)?;
                    let backend = self.local_payload_backend.clone();
                    let local_io = self.foreground_local_io_permit(1).await?;
                    copied.push(new);
                    run_local_cache_io_blocking(move || {
                        let _local_io = local_io;
                        backend
                            .put_scratch_batch(&[LocalPayloadPut {
                                object_id: new,
                                data,
                                evictable: false,
                            }])
                            .map_err(VfsError::LocalPayload)
                    })
                    .await?;
                    plan.objects.insert(old, new);
                }
            }
            Ok(())
        }
        .await;
        let result = staged.and_then(|()| {
            let rename_guard = if let Some(projections) = self.projections() {
                let guard = self.byos.rename_commit.lock();
                projections.check_rename(self, source.0, source.1, target.0, target.1)?;
                Some(guard)
            } else {
                None
            };
            let deferred = self.state.namespace.deferred.inner.lock();
            if plan.frozen.iter().any(|ino| {
                deferred.parent_updates.contains_key(ino)
                    || deferred.pending_inodes.contains_key(ino)
            }) {
                return Err(MetaError::TargetChanged.into());
            }
            let result = meta
                .demote_scratch_entry(source, target, &plan)
                .map_err(VfsError::from)?;
            drop(deferred);
            namespace_mutations.record_rename(source.0, source.1, target.0, target.1, plan.source);
            drop(rename_guard);
            Ok(result)
        });
        let result = match result {
            Ok(result) => result,
            Err(error) => {
                // The PG wrapper can report a replication bookkeeping error after redb commits.
                if !copied.is_empty()
                    && matches!(
                        meta.get_scratch_attr(plan.source),
                        Err(MetaError::InodeNotFound(_))
                    )
                    && let Err(cleanup) = self.payload_store_remove_batch_async(&copied).await
                {
                    warn!(%cleanup, "failed to remove uncommitted scratch demotion payloads");
                }
                return Err(error);
            }
        };

        self.cancel_pending_uploads_for_inodes(&plan.frozen);
        for &ino in plan.files.keys() {
            self.remove_live_extents_for_inode(ino);
            self.clear_inode_incarnation(ino);
        }
        self.invalidate_attr_read_cache(plan.frozen);
        self.bump_acl_namespace_epoch();
        drop(sessions);
        drop(restore_gate);
        if let Some(displaced) = result.displaced {
            self.invalidate_attr_read_cache([displaced.ino]);
            self.finish_scratch_displacement(
                &displaced,
                plan.displaced.is_some_and(|(_, keep_open)| keep_open),
                result.removed_object_ids,
            )
            .await;
        }
        meta.request_eager_flush();
        Ok(())
    }

    /// Settles runtime state for a scratch entry replaced by a scratch rename or demote.
    async fn finish_scratch_displacement(
        &self,
        displaced: &InodeAttr,
        keep_open: bool,
        removed_object_ids: Vec<u64>,
    ) {
        if displaced.kind == FileType::Directory {
            self.prune_over_limit_directories(|ino| ino == displaced.ino);
            self.state
                .namespace
                .dirty_attrs
                .lock()
                .remove(&displaced.ino);
            self.bump_directory_generation(displaced.ino);
            self.dentry_cache_invalidate_parent(displaced.ino);
        } else if displaced.nlink > 0 {
            // Another scratch hard link still names the inode.
        } else if keep_open {
            self.handle_table.mark_orphan(displaced.ino);
        } else {
            self.cleanup_scratch_inode_runtime_and_payloads(displaced.ino, removed_object_ids)
                .await;
        }
    }

    async fn promote_scratch_rename(
        &self,
        source: (Ino, &[u8]),
        target: (Ino, &[u8]),
        source_attr: InodeAttr,
        replace: bool,
    ) -> VfsResult<()> {
        let meta = self.sync_meta();
        self.wait_for_deferred_namespace_entry(target.0, target.1)
            .await?;
        let existing = match meta.lookup(target.0, target.1) {
            Ok(entry) => Some(entry),
            Err(MetaError::EntryNotFound { .. }) => None,
            Err(error) => return Err(error.into()),
        };
        if let Some(entry) = existing {
            if !replace {
                return Err(MetaError::EntryExists {
                    parent: target.0,
                    name: String::from_utf8_lossy(target.1).into_owned(),
                }
                .into());
            }
            if entry.kind == FileType::Directory {
                self.enforce_access(entry.ino, AccessLevel::ReadWrite)?;
            }
            self.enforce_no_known_foreign_hard_lock(entry.ino)?;
            if self.has_deferred_namespace_children(entry.ino) {
                return Err(MetaError::DirNotEmpty(entry.ino).into());
            }
        }

        let source_ino = source_attr.ino;
        // Unlike automatic promotion, explicit rename does not abort the freeze on
        // shutdown; it keeps waiting for the write gates.
        let frozen = match self
            .freeze_scratch_promote_subtree(meta.as_ref(), source_attr, &[], false, |_, _| false)
            .await?
        {
            FreezeScratchSubtreeOutcome::Ready(frozen) => frozen,
            FreezeScratchSubtreeOutcome::OverLimit { .. }
            | FreezeScratchSubtreeOutcome::Cancelled => {
                return Err(VfsError::CrossDevice);
            }
        };

        // Explicit rename promotion moves the root into tracked tables via `RenameEntry`,
        // records the rename across old/new parent dentry caches, and settles any
        // displaced tracked target.
        let namespace_mutations = self.namespace_mutations();
        let rename_guard = if let Some(projections) = self.projections() {
            let guard = self.byos.rename_commit.lock();
            projections.check_rename(self, source.0, source.1, target.0, target.1)?;
            Some(guard)
        } else {
            None
        };
        let (result, attrs) =
            meta.promote_scratch_entry(source, target, source_ino, &frozen.frozen, replace)?;
        namespace_mutations.record_rename(source.0, source.1, target.0, target.1, source_ino);
        drop(rename_guard);
        self.bump_acl_namespace_epoch();
        // Unlike automatic promotion, explicit rename leaves open-handle attrs
        // alone and drops cached attrs right before the payload hand-off.
        self.invalidate_attr_read_cache(attrs.iter().map(|attr| attr.ino));
        self.submit_promoted_subtree_uploads(&attrs);
        self.prune_over_limit_directories(|ino| frozen.frozen.contains(&ino));
        drop(frozen);
        self.finish_rename_displacement(&meta, result.displaced.as_ref())
            .await?;
        meta.request_eager_flush();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::local_dirty::PendingPayload;
    use super::super::tests::make_unstarted_test_vfs;
    use super::*;
    use bytes::Bytes;
    use studiofs_meta::schema::ROOT_INO;
    use studiofs_meta::{MetaFsOps, MetaInodes, MetaNamespace};

    #[test]
    fn posix_size_change_preserves_explicit_mtime_and_same_size() {
        let tmp = studiofs_test_support::workspace_target_tempdir("posix-size-mtime-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "posix-size-mtime");
        let attr = vfs.create(ROOT_INO, b"file", 0, 0, 0o644).unwrap();
        let explicit = SetattrArgs {
            size: Some(123),
            mtime: TimeSpec::Set(1_000_000_000),
            ..Default::default()
        };
        let changed = vfs
            .setattr_with_handle_posix(None, attr.ino, explicit)
            .unwrap();
        assert_eq!(changed.mtime, 1_000_000_000);
        let same = vfs
            .setattr_with_handle_posix(None, attr.ino, SetattrArgs::size_only(123))
            .unwrap();
        assert_eq!(same.mtime, changed.mtime);
        let changed = vfs
            .setattr_with_handle_posix(None, attr.ino, SetattrArgs::size_only(0))
            .unwrap();
        assert!(changed.mtime > same.mtime);
        assert_eq!(vfs.getattr(attr.ino).unwrap().mtime, changed.mtime);
    }

    #[test]
    fn same_size_setattr_rechecks_after_pending_write() {
        let tmp = studiofs_test_support::workspace_target_tempdir("same-size-setattr-write-race-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "same-size-setattr-write-race");
        rt.block_on(async {
            let attr = vfs.create(ROOT_INO, b"file", 0, 0, 0o644).unwrap();
            let fh = vfs
                .open_file(attr.ino, super::super::OpenFlags::RDWR, false)
                .unwrap();
            let permit = vfs
                .state
                .file_session
                .enter_op(attr.ino, FileSessionOperation::Write)
                .await;
            let setter = vfs.clone();
            let task = tokio::task::spawn_blocking(move || {
                setter.setattr(
                    attr.ino,
                    SetattrArgs {
                        size: Some(0),
                        ..SetattrArgs::default()
                    },
                )
            });
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    if vfs
                        .state
                        .file_session
                        .debug_snapshot(attr.ino)
                        .is_some_and(|s| s.queued_ops > 0)
                    {
                        break;
                    }
                    assert!(!task.is_finished(), "size setattr must wait for the writer");
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            vfs.record_writer_stack_state_bytes(fh, attr.ino, 0, b"payload")
                .await
                .unwrap();
            drop(permit);
            assert_eq!(task.await.unwrap().unwrap().size, 0);
            assert_eq!(vfs.state.writer_stack.dirty_bytes_for_inode(attr.ino), 0);
        });
    }

    #[test]
    fn same_size_setattr_skips_strict_flush_and_keeps_ctime() {
        let tmp = studiofs_test_support::workspace_target_tempdir("same-size-setattr-noop-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "same-size-setattr-noop");
        rt.block_on(async {
            let attr = vfs.create(ROOT_INO, b"file", 0, 0, 0o644).unwrap();
            let fh = vfs
                .open_file(attr.ino, super::super::OpenFlags::RDWR, false)
                .unwrap();
            vfs.record_writer_stack_state_bytes(fh, attr.ino, 0, b"payload")
                .await
                .unwrap();
            let before = vfs.getattr(attr.ino).unwrap();
            assert_eq!(before.size, 7);
            let dirty_before = vfs.state.writer_stack.dirty_bytes_for_inode(attr.ino);
            assert!(dirty_before > 0);
            let setter = vfs.clone();
            let after = tokio::task::spawn_blocking(move || {
                setter.setattr(attr.ino, SetattrArgs::size_only(7))
            })
            .await
            .unwrap()
            .unwrap();
            assert_eq!(after.size, 7);
            assert_eq!(
                after.ctime, before.ctime,
                "same-size setattr must not touch ctime"
            );
            assert_eq!(
                vfs.state.writer_stack.dirty_bytes_for_inode(attr.ino),
                dirty_before,
                "same-size setattr must not force a strict flush"
            );
        });
    }

    #[test]
    fn deferred_setattr_waits_for_flush_that_retires_dirty_attr() {
        let tmp = studiofs_test_support::workspace_target_tempdir("deferred-setattr-flush-race-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "deferred-setattr-flush-race");
        let runtime = rt.handle().clone();
        rt.block_on(async {
            let attr = vfs.create(ROOT_INO, b"file", 0, 0, 0o644).unwrap();
            let fh = vfs
                .open_file(attr.ino, super::super::OpenFlags::RDWR, false)
                .unwrap();
            let flush = vfs
                .state
                .file_session
                .enter_op(attr.ino, FileSessionOperation::Flush)
                .await;
            let setter = vfs.clone();
            let task = tokio::task::spawn_blocking(move || {
                setter.setattr_attr_only_deferred_metadata(
                    attr.ino,
                    SetattrArgs {
                        mode: Some(0o600),
                        ..SetattrArgs::default()
                    },
                    &runtime,
                )
            });
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    if vfs
                        .state
                        .file_session
                        .debug_snapshot(attr.ino)
                        .is_some_and(|s| s.queued_ops > 0)
                    {
                        break;
                    }
                    assert!(
                        !task.is_finished(),
                        "deferred setattr must wait for the flush"
                    );
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            vfs.record_writer_stack_state_bytes(fh, attr.ino, 0, b"payload")
                .await
                .unwrap();
            vfs.materialize_writer_stack_for_inode(attr.ino)
                .await
                .unwrap();
            vfs.flush_local_dirty_state(attr.ino, LocalSyncPolicy::Strict)
                .await
                .unwrap();
            assert!(vfs.peek_dirty_attr(attr.ino).is_none());
            drop(flush);
            let result = task.await.unwrap().unwrap();
            assert_eq!(result.size, 7);
            vfs.drain_deferred_namespace_metadata_for_barrier()
                .await
                .unwrap();
            assert_eq!(vfs.getattr(attr.ino).unwrap().size, 7);
        });
    }

    #[test]
    fn synchronous_attr_only_setattr_waits_for_writer_and_keeps_size() {
        let tmp = studiofs_test_support::workspace_target_tempdir("sync-setattr-write-race-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "sync-setattr-write-race");
        rt.block_on(async {
            let attr = vfs.create(ROOT_INO, b"file", 0, 0, 0o644).unwrap();
            let permit = vfs
                .state
                .file_session
                .enter_op(attr.ino, FileSessionOperation::Write)
                .await;
            let setter = vfs.clone();
            let task = tokio::task::spawn_blocking(move || {
                setter.setattr(
                    attr.ino,
                    SetattrArgs {
                        mode: Some(0o600),
                        ..SetattrArgs::default()
                    },
                )
            });
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    if vfs
                        .state
                        .file_session
                        .debug_snapshot(attr.ino)
                        .is_some_and(|s| s.queued_ops > 0)
                    {
                        break;
                    }
                    assert!(!task.is_finished(), "setattr must wait for the writer");
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            let mut updated = attr.clone();
            updated.size = 33586;
            vfs.state
                .namespace
                .dirty_attrs
                .lock()
                .insert(attr.ino, updated);
            drop(permit);
            let result = task.await.unwrap().unwrap();
            assert_eq!(result.size, 33586);
            assert_eq!(result.mode & 0o777, 0o600);
        });
    }

    #[test]
    fn deferred_setattr_does_not_overwrite_newer_dirty_write_size() {
        let tmp = studiofs_test_support::workspace_target_tempdir("deferred-setattr-write-race-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "deferred-setattr-write-race");
        let stale = InodeAttr::new_file(9_000_905, ROOT_INO, 0, 0, 0o644);
        let mut current = stale.clone();
        current.size = 33586;
        vfs.state
            .namespace
            .dirty_attrs
            .lock()
            .insert(stale.ino, current);
        let args = SetattrArgs {
            mode: Some(0o600),
            ..SetattrArgs::default()
        };
        vfs.enqueue_deferred_namespace_op(
            None,
            stale.clone(),
            DeferredNamespaceOp::SetAttr {
                attr: stale.clone(),
                args,
            },
        )
        .unwrap();
        let attr = vfs.peek_dirty_attr(stale.ino).unwrap();
        assert_eq!(attr.size, 33586);
        assert_eq!(attr.mode & 0o777, 0o600);
    }

    #[test]
    fn dropped_deleted_inode_setattrs_settle_only_after_their_batch() {
        let tmp = studiofs_test_support::workspace_target_tempdir("dropped-setattr-settle-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "dropped-setattr-settle");
        let live = InodeAttr::new_file(9_000_901, ROOT_INO, 0, 0, 0o644);
        let deleted = InodeAttr::new_file(9_000_902, ROOT_INO, 0, 0, 0o644);
        for attr in [&live, &deleted, &deleted] {
            vfs.enqueue_deferred_namespace_op(
                None,
                attr.clone(),
                DeferredNamespaceOp::SetAttr {
                    attr: attr.clone(),
                    args: SetattrArgs {
                        mode: Some(0o600),
                        ..SetattrArgs::default()
                    },
                },
            )
            .expect("admit deferred setattr");
        }
        let mut batch: Vec<_> =
            std::mem::take(&mut vfs.state.namespace.deferred.inner.lock().queue)
                .into_iter()
                .collect();
        let settled_before = vfs.state.namespace.deferred.inner.lock().settled_operations;

        let mut dropped = Vec::new();
        let dropped_count =
            StudioVfs::take_deleted_inode_deferred_setattrs(&mut batch, deleted.ino, &mut dropped);

        assert_eq!(dropped_count, 2);
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].ino(), live.ino);
        {
            let inner = vfs.state.namespace.deferred.inner.lock();
            // A barrier compares this count with its cutoff; it must not move
            // while the live operation still awaits its commit.
            assert_eq!(inner.settled_operations, settled_before);
            assert!(inner.pending_inodes.contains_key(&deleted.ino));
        }

        vfs.settle_deferred_namespace_ops_after_batch(&dropped);
        let inner = vfs.state.namespace.deferred.inner.lock();
        assert_eq!(inner.settled_operations, settled_before + 2);
        assert!(!inner.pending_inodes.contains_key(&deleted.ino));
        assert!(inner.pending_inodes.contains_key(&live.ino));
        assert_eq!(inner.backlog_operations, 1);
    }

    #[test]
    fn conflict_abandoned_ops_settle_only_after_their_batch() {
        let tmp = studiofs_test_support::workspace_target_tempdir("conflict-abandon-settle-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "conflict-abandon-settle");
        let live = InodeAttr::new_file(9_000_911, ROOT_INO, 0, 0, 0o644);
        let conflicted = InodeAttr::new_file(9_000_912, ROOT_INO, 0, 0, 0o644);
        let setattr = || DeferredNamespaceOp::SetAttr {
            attr: conflicted.clone(),
            args: SetattrArgs {
                mode: Some(0o600),
                ..SetattrArgs::default()
            },
        };
        let independent = InodeAttr::new_file(9_000_913, ROOT_INO, 0, 0, 0o644);
        for (attr, name) in [
            (&live, b"live.txt"),
            (&conflicted, b"lost.txt"),
            (&independent, b"next.txt"),
        ] {
            vfs.enqueue_deferred_namespace_op(
                Some(DeferredNamespaceKey::new(ROOT_INO, name)),
                attr.clone(),
                DeferredNamespaceOp::CreateFile {
                    attr: attr.clone(),
                    parent: ROOT_INO,
                    name: name.to_vec(),
                    uid: 0,
                    gid: 0,
                    mode: 0o644,
                },
            )
            .expect("admit deferred create");
        }
        for _ in 0..2 {
            vfs.enqueue_deferred_namespace_op(None, conflicted.clone(), setattr())
                .expect("admit deferred setattr");
        }
        // The batch holds the live and conflicted creates plus the first setattr;
        // the independent create and the second setattr stay queued, in that order.
        let mut batch: Vec<_> = {
            let mut inner = vfs.state.namespace.deferred.inner.lock();
            let mut batch: Vec<_> = inner.queue.drain(..2).collect();
            let independent_op = inner.queue.pop_front().expect("independent create");
            batch.extend(inner.queue.pop_front());
            inner.queue.push_front(independent_op);
            batch
        };
        let abandoned = batch.split_off(1);
        let settled_before = vfs.state.namespace.deferred.inner.lock().settled_operations;

        let _guard = rt.enter();
        let mut unsettled = Vec::new();
        let queued_abandoned = vfs.abandon_failed_deferred_namespace_batch(
            abandoned,
            &VfsError::Other("entry already exists".to_string()),
            &mut unsettled,
        );

        assert_eq!(queued_abandoned, 1);
        // Only the in-batch operations wait for the batch; the queued setattr
        // follows the still-queued independent create.
        assert_eq!(unsettled.len(), 2);
        {
            let inner = vfs.state.namespace.deferred.inner.lock();
            // A barrier compares this count with its cutoff; it must not move
            // while the live create still awaits its commit.
            assert_eq!(inner.settled_operations, settled_before);
            assert_eq!(inner.queue.len(), 2);
            assert!(inner.errors.contains_key(&conflicted.ino));
            assert!(!inner.attrs.contains_key(&conflicted.ino));
            assert!(inner.pending_inodes.contains_key(&conflicted.ino));
        }

        vfs.settle_deferred_namespace_ops_after_batch(&unsettled);
        assert_eq!(
            vfs.state.namespace.deferred.inner.lock().settled_operations,
            settled_before + 2
        );
        assert_eq!(batch.len(), 1);

        // The next batch commits the independent create and settles the
        // abandoned setattr behind it.
        let mut next = Vec::new();
        vfs.pop_deferred_namespace_batch(DEFERRED_NAMESPACE_BATCH_MAX_OPERATIONS, None, &mut next);
        let mut abandoned_queued = Vec::new();
        vfs.take_abandoned_deferred_namespace_ops(&mut next, &mut abandoned_queued);
        assert_eq!(next.len(), 1);
        assert_eq!(next[0].ino(), independent.ino);
        assert_eq!(abandoned_queued.len(), 1);
        assert_eq!(abandoned_queued[0].ino(), conflicted.ino);

        vfs.settle_deferred_namespace_ops_after_batch(&abandoned_queued);
        let inner = vfs.state.namespace.deferred.inner.lock();
        assert_eq!(inner.settled_operations, settled_before + 3);
        assert!(!inner.pending_inodes.contains_key(&conflicted.ino));
        assert!(inner.pending_inodes.contains_key(&live.ino));
        assert!(inner.pending_inodes.contains_key(&independent.ino));
        assert_eq!(inner.backlog_operations, 2);
    }

    #[test]
    fn no_replace_missing_source_precedes_filtered_destination_rejection() {
        let tmp = studiofs_test_support::workspace_target_tempdir("rename-missing-source-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "rename-missing-source");

        assert!(matches!(
            vfs.rename(ROOT_INO, b"missing", ROOT_INO, b".fseventsd", false),
            Err(VfsError::Meta(MetaError::EntryNotFound { .. }))
        ));
    }

    #[test]
    fn no_replace_returns_collision_for_filtered_destination() {
        let tmp = studiofs_test_support::workspace_target_tempdir("rename-filtered-");
        let (_rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "rename-filtered");
        let source = meta.create_file(ROOT_INO, b"source", 0, 0, 0o644).unwrap();
        let target =
            vfs.create_ignored_entry(ROOT_INO, b".fseventsd", 0, 0, 0o600, FileType::RegularFile);

        assert!(matches!(
            vfs.rename(ROOT_INO, b"source", ROOT_INO, b".fseventsd", false),
            Err(VfsError::Meta(MetaError::EntryExists { .. }))
        ));
        assert_eq!(meta.lookup(ROOT_INO, b"source").unwrap().ino, source.ino);
        assert_eq!(vfs.lookup(ROOT_INO, b".fseventsd").unwrap().ino, target.ino);
    }

    /// Period 0 refuses a no-replace move onto an existing trash name and keeps the source.
    #[test]
    fn no_replace_preserves_source_for_trash_collision() {
        let tmp = studiofs_test_support::workspace_target_tempdir("rename-trash-");
        let (_rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "rename-trash");
        let source = meta.create_file(ROOT_INO, b"source", 0, 0, 0o644).unwrap();
        let trash = meta
            .create_dir(ROOT_INO, b"$RECYCLE.BIN", 0, 0, 0o755)
            .unwrap();
        let existing = meta
            .create_file(trash.ino, b"destination", 0, 0, 0o644)
            .unwrap();

        assert!(matches!(
            vfs.rename(ROOT_INO, b"source", trash.ino, b"destination", false),
            Err(VfsError::Meta(MetaError::EntryExists { .. }))
        ));
        assert_eq!(meta.lookup(ROOT_INO, b"source").unwrap().ino, source.ino);
        assert_eq!(
            meta.lookup(trash.ino, b"destination").unwrap().ino,
            existing.ino
        );
    }

    /// Period 0 with a fresh trash name is a direct delete (OS "do not use the Recycle Bin").
    #[test]
    fn period_zero_fresh_trash_name_is_direct_delete() {
        let tmp = studiofs_test_support::workspace_target_tempdir("rename-direct-");
        let (_rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "rename-direct");
        meta.create_file(ROOT_INO, b"source", 0, 0, 0o644).unwrap();
        let trash = meta
            .create_dir(ROOT_INO, b"$RECYCLE.BIN", 0, 0, 0o755)
            .unwrap();

        vfs.rename(ROOT_INO, b"source", trash.ino, b"destination", false)
            .expect("period zero deletes the source");
        assert!(meta.lookup(ROOT_INO, b"source").is_err());
        assert!(meta.lookup(trash.ino, b"destination").is_err());
    }

    /// A positive period retains a move into the trash root as one `$R` view.
    #[test]
    fn positive_period_retains_trash_root_move() {
        use studiofs_meta::trash::MetaVolumeSettings;
        let tmp = studiofs_test_support::workspace_target_tempdir("rename-retain-");
        let (_rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "rename-retain");
        meta.compare_and_set_trash_days(0, 7).unwrap().unwrap();
        meta.create_file(ROOT_INO, b"source", 0, 0, 0o644).unwrap();
        let trash = meta
            .create_dir(ROOT_INO, b"$RECYCLE.BIN", 0, 0, 0o755)
            .unwrap();

        vfs.rename(ROOT_INO, b"source", trash.ino, b"destination", false)
            .expect("positive period retains the source");
        assert!(meta.lookup(ROOT_INO, b"source").is_err());
        let views = vfs.readdir(trash.ino).expect("list trash root");
        // One receipt projects as a `$R` view and its paired `$I` record.
        let mut names: Vec<_> = views.iter().map(|entry| entry.name.clone()).collect();
        names.sort();
        assert_eq!(names.len(), 2, "one retained pair");
        assert!(names[0].starts_with(b"$I") && names[1].starts_with(b"$R"));
    }

    #[must_use = "bind this guard so the snapshot hook remains armed for the test scope"]
    struct DanglingSnapshotHookGuard;

    impl DanglingSnapshotHookGuard {
        fn arm(hook: Box<dyn FnOnce()>) -> Self {
            RMDIR_AFTER_DANGLING_SNAPSHOT_HOOK.with(|slot| {
                assert!(slot.borrow().is_none(), "snapshot hook already armed");
                *slot.borrow_mut() = Some(hook);
            });
            Self
        }
    }

    impl Drop for DanglingSnapshotHookGuard {
        fn drop(&mut self) {
            RMDIR_AFTER_DANGLING_SNAPSHOT_HOOK.with(|slot| {
                slot.borrow_mut().take();
            });
        }
    }

    #[test]
    fn dangling_snapshot_hook_is_cleared_during_unwind() {
        let result = std::panic::catch_unwind(|| {
            let _hook = DanglingSnapshotHookGuard::arm(Box::new(|| {}));
            panic!("fail before the snapshot hook runs");
        });
        assert!(result.is_err());
        assert!(RMDIR_AFTER_DANGLING_SNAPSHOT_HOOK.with(|slot| slot.borrow().is_none()));
    }

    #[test]
    fn rmdir_retargets_after_rename_while_waiting_for_namespace_barrier() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};

        for deferred in [false, true] {
            let tmp = studiofs_test_support::workspace_target_tempdir("rmdir-retarget-");
            let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "rmdir-retarget");
            rt.block_on(async {
                let old = vfs.mkdir(ROOT_INO, b"target", 0, 0, 0o755).unwrap();
                let replacement = vfs.mkdir(ROOT_INO, b"replacement", 0, 0, 0o700).unwrap();
                if deferred {
                    // Keep both deferred attrs queued so a wrong nlink update stays observable.
                    vfs.state
                        .namespace
                        .deferred
                        .batch_linger_override_ms
                        .store(3_600_000, std::sync::atomic::Ordering::Release);
                    for ino in [old.ino, replacement.ino] {
                        vfs.setattr_attr_only_deferred_metadata(
                            ino,
                            SetattrArgs {
                                mode: Some(0o750),
                                ..SetattrArgs::default()
                            },
                            rt.handle(),
                        )
                        .unwrap();
                    }
                } else {
                    vfs.getattr(replacement.ino).unwrap();
                    assert!(
                        vfs.state
                            .namespace
                            .attr_read_cache
                            .lock()
                            .contains(replacement.ino)
                    );
                }
                let old_gate = vfs
                    .state
                    .file_session
                    .enter_op(old.ino, FileSessionOperation::Delete)
                    .await;
                let mut removal = std::pin::pin!(vfs.rmdir_inner(ROOT_INO, b"target"));
                let mut cx = Context::from_waker(Waker::noop());
                assert!(matches!(removal.as_mut().poll(&mut cx), Poll::Pending));

                vfs.rename_inner(ROOT_INO, b"target", ROOT_INO, b"survivor", false)
                    .await
                    .unwrap();
                vfs.rename_inner(ROOT_INO, b"replacement", ROOT_INO, b"target", false)
                    .await
                    .unwrap();
                let replacement_gate = vfs
                    .state
                    .file_session
                    .enter_op(replacement.ino, FileSessionOperation::Delete)
                    .await;
                drop(old_gate);
                assert!(
                    matches!(removal.as_mut().poll(&mut cx), Poll::Pending),
                    "rmdir must wait on the replacement directory's barrier"
                );
                drop(replacement_gate);
                let removed = tokio::time::timeout(Duration::from_secs(2), removal)
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();

                assert_eq!(removed.ino, replacement.ino);
                assert_eq!(removed.mode & 0o777, if deferred { 0o750 } else { 0o700 });
                for ino in [ROOT_INO, old.ino, replacement.ino] {
                    assert!(
                        vfs.state.file_session.debug_snapshot(ino).is_none(),
                        "rmdir must retire idle namespace sessions for inode {ino}"
                    );
                }
                assert_eq!(meta.lookup(ROOT_INO, b"survivor").unwrap().ino, old.ino);
                assert_eq!(vfs.getattr(old.ino).unwrap().nlink, 2);
                if deferred {
                    assert_eq!(vfs.getattr(replacement.ino).unwrap().nlink, 0);
                } else {
                    assert!(matches!(vfs.getattr(replacement.ino),
                    Err(VfsError::Meta(MetaError::InodeNotFound(ino))) if ino == replacement.ino));
                }
                assert!(
                    !vfs.state
                        .namespace
                        .attr_read_cache
                        .lock()
                        .contains(replacement.ino)
                );
                assert!(matches!(
                    meta.get_attr(replacement.ino),
                    Err(MetaError::InodeNotFound(_))
                ));
                vfs.drain_deferred_namespace_metadata_for_barrier()
                    .await
                    .unwrap();
                vfs.shutdown(Duration::from_secs(2)).await.unwrap();
                assert!(matches!(
                    meta.get_attr(replacement.ino),
                    Err(MetaError::InodeNotFound(_))
                ));
                assert!(vfs.peek_dirty_attr(replacement.ino).is_none());
                assert!(matches!(vfs.getattr(replacement.ino),
                    Err(VfsError::Meta(MetaError::InodeNotFound(ino))) if ino == replacement.ino));
            });
        }
    }

    #[test]
    fn rmdir_waits_for_deferred_replacement_after_target_barrier() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};

        let tmp = studiofs_test_support::workspace_target_tempdir("rmdir-deferred-replacement-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "rmdir-deferred-replacement");
        rt.block_on(async {
            let old = vfs.mkdir(ROOT_INO, b"target", 0, 0, 0o755).unwrap();
            let old_gate = vfs
                .state
                .file_session
                .enter_op(old.ino, FileSessionOperation::Delete)
                .await;
            let mut removal = std::pin::pin!(vfs.rmdir_inner(ROOT_INO, b"target"));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(matches!(removal.as_mut().poll(&mut cx), Poll::Pending));
            vfs.rename_inner(ROOT_INO, b"target", ROOT_INO, b"survivor", false)
                .await
                .unwrap();
            vfs.state
                .namespace
                .deferred
                .batch_linger_override_ms
                .store(3_600_000, Ordering::Release);
            let replacement = vfs
                .mkdir_with_deferred_metadata_admission(
                    ROOT_INO,
                    b"target",
                    0,
                    0,
                    0o700,
                    rt.handle(),
                )
                .unwrap();
            assert_eq!(
                vfs.lookup(ROOT_INO, b"target").unwrap().ino,
                replacement.ino
            );
            assert!(meta.lookup(ROOT_INO, b"target").is_err());
            drop(old_gate);
            assert!(
                matches!(removal.as_mut().poll(&mut cx), Poll::Pending),
                "rmdir must wait for the admitted replacement's metadata"
            );
            vfs.drain_deferred_namespace_metadata_for_barrier()
                .await
                .unwrap();
            let removed = tokio::time::timeout(Duration::from_secs(2), removal)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(removed.ino, replacement.ino);
            assert_eq!(meta.lookup(ROOT_INO, b"survivor").unwrap().ino, old.ino);
            assert!(meta.lookup(ROOT_INO, b"target").is_err());
        });
    }

    #[test]
    fn rmdir_resets_skipped_heal_state_when_target_changes() {
        let tmp = studiofs_test_support::workspace_target_tempdir("rmdir-retarget-heal-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "rmdir-retarget-heal");
        let old = meta.create_dir(ROOT_INO, b"target", 0, 0, 0o755).unwrap();
        let replacement = meta
            .create_dir(ROOT_INO, b"replacement", 0, 0, 0o700)
            .unwrap();
        let old_child = meta.create_file(old.ino, b"child", 0, 0, 0o644).unwrap();
        let new_child = meta
            .create_file(replacement.ino, b"child", 0, 0, 0o644)
            .unwrap();
        meta.remove_attr(old_child.ino).unwrap();
        meta.remove_attr(new_child.ino).unwrap();
        let hook_meta = meta.clone();
        let _hook = DanglingSnapshotHookGuard::arm(Box::new(move || {
            let mut changed = hook_meta.remove_entry(old.ino, b"child").unwrap();
            changed.ino += 10_000;
            hook_meta.add_entry(old.ino, b"child", &changed).unwrap();
            hook_meta
                .rename_atomic(ROOT_INO, b"target", ROOT_INO, b"survivor", false, false)
                .unwrap();
            hook_meta
                .rename_atomic(ROOT_INO, b"replacement", ROOT_INO, b"target", false, false)
                .unwrap();
            RMDIR_AFTER_DANGLING_SNAPSHOT_HOOK.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move || {
                    hook_meta.remove_entry(replacement.ino, b"child").unwrap();
                }));
            });
        }));
        let removed = rt
            .block_on(vfs.rmdir_inner(ROOT_INO, b"target"))
            .unwrap()
            .unwrap();
        assert_eq!(removed.ino, replacement.ino);
        assert_eq!(meta.lookup(ROOT_INO, b"survivor").unwrap().ino, old.ino);
    }

    #[test]
    fn rmdir_skipped_heal_preserves_later_delete_settle_budget() {
        use std::cell::RefCell;
        use std::future::Future;
        use std::rc::Rc;
        use std::task::{Context, Poll, Waker};

        let tmp = studiofs_test_support::workspace_target_tempdir("rmdir-settle-budget-");
        let (_fixture_rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "rmdir-settle-budget");
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        let parent = meta.create_dir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap();
        let child = meta.create_file(parent.ino, b"child", 0, 0, 0o644).unwrap();
        let delete_gate = Rc::new(RefCell::new(None));
        let hook_gate = delete_gate.clone();
        let hook_vfs = vfs.clone();
        let hook_meta = meta.clone();
        let _hook = DanglingSnapshotHookGuard::arm(Box::new(move || {
            hook_meta.remove_entry(parent.ino, b"child").unwrap();
            hook_meta.remove_attr(child.ino).unwrap();
            let replacement = hook_meta
                .create_file(parent.ino, b"child", 0, 0, 0o644)
                .unwrap();
            RMDIR_AFTER_DANGLING_SNAPSHOT_HOOK.with(|slot| {
                *slot.borrow_mut() = Some(Box::new(move || {
                    let mut enter = std::pin::pin!(
                        hook_vfs
                            .state
                            .file_session
                            .enter_op(replacement.ino, FileSessionOperation::Delete)
                    );
                    let mut cx = Context::from_waker(Waker::noop());
                    let Poll::Ready(gate) = enter.as_mut().poll(&mut cx) else {
                        panic!("replacement delete gate must be uncontended");
                    };
                    *hook_gate.borrow_mut() = Some(gate);
                }));
            });
        }));

        rt.block_on(async {
            let mut removal = std::pin::pin!(vfs.rmdir_inner(ROOT_INO, b"parent"));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(matches!(removal.as_mut().poll(&mut cx), Poll::Pending));
            assert!(
                delete_gate.borrow().is_some(),
                "rmdir reached the later delete barrier"
            );
            drop(delete_gate.borrow_mut().take());
            let started = tokio::time::Instant::now();
            assert!(matches!(
                removal.await,
                Err(VfsError::Meta(MetaError::DirNotEmpty(ino))) if ino == parent.ino
            ));
            assert_eq!(
                started.elapsed(),
                RMDIR_INFLIGHT_RETRY_DELAY * u32::from(RMDIR_SETTLE_RETRY_ATTEMPTS),
                "the immediate recheck must not consume a settle wait"
            );
        });
        assert!(meta.lookup(parent.ino, b"child").is_ok());
    }

    #[test]
    fn rmdir_with_live_child_returns_not_empty_without_waiting() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};

        let tmp = studiofs_test_support::workspace_target_tempdir("rmdir-live-child-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "rmdir-live-child");
        let parent = meta.create_dir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap();
        meta.create_file(parent.ino, b"child", 0, 0, 0o644).unwrap();
        let _runtime = rt.enter();
        let mut removal = std::pin::pin!(vfs.rmdir_inner(ROOT_INO, b"parent"));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            removal.as_mut().poll(&mut cx),
            Poll::Ready(Err(VfsError::Meta(MetaError::DirNotEmpty(ino)))) if ino == parent.ino
        ));
        assert!(meta.lookup(parent.ino, b"child").is_ok());
    }

    #[test]
    fn rmdir_bounds_retries_when_dangling_child_keeps_changing() {
        use std::cell::Cell;
        use std::future::Future;
        use std::rc::Rc;
        use std::task::{Context, Poll, Waker};

        fn changing_child_hook(
            meta: Arc<studiofs_meta::RedbMetaEngine>,
            parent: Ino,
            attempts: Rc<Cell<usize>>,
        ) -> Box<dyn FnOnce()> {
            Box::new(move || {
                let mut entry = meta.remove_entry(parent, b"child").unwrap();
                entry.ino += 1;
                meta.add_entry(parent, b"child", &entry).unwrap();
                attempts.set(attempts.get() + 1);
                RMDIR_AFTER_DANGLING_SNAPSHOT_HOOK.with(|slot| {
                    *slot.borrow_mut() = Some(changing_child_hook(meta, parent, attempts));
                });
            })
        }

        let tmp = studiofs_test_support::workspace_target_tempdir("rmdir-skipped-heal-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "rmdir-skipped-heal");
        let parent = meta.create_dir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap();
        let child = meta.create_file(parent.ino, b"child", 0, 0, 0o644).unwrap();
        meta.remove_attr(child.ino).unwrap();
        let attempts = Rc::new(Cell::new(0));
        let _hook = DanglingSnapshotHookGuard::arm(changing_child_hook(
            meta.clone(),
            parent.ino,
            attempts.clone(),
        ));
        let _runtime = rt.enter();
        let mut removal = std::pin::pin!(vfs.rmdir_inner(ROOT_INO, b"parent"));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            removal.as_mut().poll(&mut cx),
            Poll::Ready(Err(VfsError::Meta(MetaError::DirNotEmpty(ino)))) if ino == parent.ino
        ));
        assert_eq!(
            attempts.get(),
            2,
            "allow only one retry after a skipped heal"
        );
        assert!(meta.lookup(parent.ino, b"child").is_ok());
    }

    #[test]
    fn healing_preserves_same_binding_after_attribute_reconciliation() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "recovered-binding");
        let attr = meta.create_file(ROOT_INO, b"file", 0, 0, 0o644).unwrap();
        meta.remove_attr(attr.ino).unwrap();
        assert!(matches!(
            meta.get_attr(attr.ino),
            Err(MetaError::InodeNotFound(_))
        ));
        meta.set_attr(&attr).unwrap();
        assert!(!vfs.heal_orphaned_dentry(ROOT_INO, b"file", attr.ino));
        assert_eq!(meta.lookup(ROOT_INO, b"file").unwrap().ino, attr.ino);
    }

    #[test]
    fn healing_replaced_dentry_clears_missing_inode_state_only() {
        let tmp = studiofs_test_support::workspace_target_tempdir("heal-runtime-state-");
        let (_rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "heal-runtime-state-replacement");
        let name = b"replaced-dangling-entry";
        let missing = meta
            .create_file(ROOT_INO, name, 0, 0, 0o644)
            .expect("create original entry");
        let cached_missing = vfs
            .getattr_unchecked(missing.ino)
            .expect("cache original attrs");
        let mut stale_dirty_attr = cached_missing.clone();
        stale_dirty_attr.size = 5;
        vfs.state
            .namespace
            .dirty_attrs
            .lock()
            .insert(missing.ino, stale_dirty_attr.clone());
        vfs.state.local_dirty.pending_payloads.lock().insert(
            (missing.ino, 0),
            PendingPayload {
                data: Bytes::from_static(b"stale"),
                dirty: true,
                reserved_object_id: None,
                persisted_len: None,
            },
        );
        vfs.state
            .local_dirty
            .pending_payload_indexes
            .lock()
            .entry(missing.ino)
            .or_default()
            .insert(0);
        vfs.state
            .local_dirty
            .pending_bytes
            .fetch_add(5, std::sync::atomic::Ordering::Relaxed);
        vfs.refresh_inode_incarnation_state_from_attr(missing.ino, &stale_dirty_attr);

        meta.remove_entry(ROOT_INO, name)
            .expect("remove original binding");
        meta.remove_attr(missing.ino)
            .expect("remove original inode");
        let replacement = meta
            .create_file(ROOT_INO, name, 0, 0, 0o644)
            .expect("create replacement binding");
        assert!(matches!(
            meta.get_attr(missing.ino),
            Err(MetaError::InodeNotFound(found)) if found == missing.ino
        ));

        let cached_replacement = vfs
            .getattr_unchecked(replacement.ino)
            .expect("cache replacement attrs");
        let mut replacement_dirty_attr = cached_replacement.clone();
        replacement_dirty_attr.size = 4;
        vfs.state
            .namespace
            .dirty_attrs
            .lock()
            .insert(replacement.ino, replacement_dirty_attr.clone());
        vfs.state.local_dirty.pending_payloads.lock().insert(
            (replacement.ino, 0),
            PendingPayload {
                data: Bytes::from_static(b"keep"),
                dirty: true,
                reserved_object_id: None,
                persisted_len: None,
            },
        );
        vfs.state
            .local_dirty
            .pending_payload_indexes
            .lock()
            .entry(replacement.ino)
            .or_default()
            .insert(0);
        vfs.state
            .local_dirty
            .pending_bytes
            .fetch_add(4, std::sync::atomic::Ordering::Relaxed);
        vfs.refresh_inode_incarnation_state_from_attr(replacement.ino, &replacement_dirty_attr);

        assert!(
            !vfs.heal_orphaned_dentry(ROOT_INO, name, missing.ino),
            "conditional repair must not report removing the replacement"
        );

        assert!(
            !vfs.state
                .namespace
                .dirty_attrs
                .lock()
                .contains_key(&missing.ino)
        );
        assert!(
            !vfs.state
                .namespace
                .attr_read_cache
                .lock()
                .contains(missing.ino)
        );
        assert!(
            !vfs.state
                .local_dirty
                .pending_payloads
                .lock()
                .contains_key(&(missing.ino, 0))
        );
        assert!(
            !vfs.state
                .incarnation
                .inode_incarnations
                .lock()
                .contains_key(&missing.ino)
        );
        assert!(
            vfs.state
                .namespace
                .dirty_attrs
                .lock()
                .contains_key(&replacement.ino)
        );
        assert!(
            vfs.state
                .namespace
                .attr_read_cache
                .lock()
                .contains(replacement.ino)
        );
        assert!(
            vfs.state
                .local_dirty
                .pending_payloads
                .lock()
                .contains_key(&(replacement.ino, 0))
        );
        assert!(
            vfs.state
                .incarnation
                .inode_incarnations
                .lock()
                .contains_key(&replacement.ino)
        );
        assert_eq!(
            meta.lookup(ROOT_INO, name)
                .expect("replacement binding")
                .ino,
            replacement.ino
        );
    }

    #[test]
    fn healing_changed_dentry_preserves_runtime_state_for_live_expected_inode() {
        let tmp = studiofs_test_support::workspace_target_tempdir("heal-live-state-");
        let (_rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "heal-live-state-moved-inode");
        let name = b"moved-dangling-entry";
        let moved_name = b"moved-live-inode";
        let live = meta
            .create_file(ROOT_INO, name, 0, 0, 0o644)
            .expect("create original entry");
        let cached_attr = vfs
            .getattr_unchecked(live.ino)
            .expect("cache original attrs");
        let mut dirty_attr = cached_attr.clone();
        dirty_attr.size = 4;
        vfs.state
            .namespace
            .dirty_attrs
            .lock()
            .insert(live.ino, dirty_attr.clone());
        vfs.state.local_dirty.pending_payloads.lock().insert(
            (live.ino, 0),
            PendingPayload {
                data: Bytes::from_static(b"live"),
                dirty: true,
                reserved_object_id: None,
                persisted_len: None,
            },
        );
        vfs.state
            .local_dirty
            .pending_payload_indexes
            .lock()
            .entry(live.ino)
            .or_default()
            .insert(0);
        vfs.state
            .local_dirty
            .pending_bytes
            .fetch_add(4, std::sync::atomic::Ordering::Relaxed);
        vfs.refresh_inode_incarnation_state_from_attr(live.ino, &dirty_attr);

        meta.rename_atomic(ROOT_INO, name, ROOT_INO, moved_name, true, false)
            .expect("move expected inode to a live binding");
        let replacement = meta
            .create_file(ROOT_INO, name, 0, 0, 0o644)
            .expect("create replacement at original name");

        assert!(
            !vfs.heal_orphaned_dentry(ROOT_INO, name, live.ino),
            "conditional repair must not remove the replacement"
        );

        assert!(
            vfs.state
                .namespace
                .dirty_attrs
                .lock()
                .contains_key(&live.ino)
        );
        assert!(
            vfs.state
                .namespace
                .attr_read_cache
                .lock()
                .contains(live.ino)
        );
        assert!(
            vfs.state
                .local_dirty
                .pending_payloads
                .lock()
                .contains_key(&(live.ino, 0))
        );
        assert!(
            vfs.state
                .incarnation
                .inode_incarnations
                .lock()
                .contains_key(&live.ino)
        );
        assert_eq!(
            meta.lookup(ROOT_INO, moved_name)
                .expect("moved live binding")
                .ino,
            live.ino
        );
        assert_eq!(
            meta.lookup(ROOT_INO, name)
                .expect("replacement binding")
                .ino,
            replacement.ino
        );
    }

    #[test]
    fn rmdir_retries_when_snapshotted_child_disappears_before_repair() {
        let tmp = studiofs_test_support::workspace_target_tempdir("rmdir-scan-race-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "rmdir-scan-race");
        let parent = meta
            .create_dir(ROOT_INO, b"parent", 0, 0, 0o755)
            .expect("create parent directory");
        let child = meta
            .create_file(parent.ino, b"child", 0, 0, 0o644)
            .expect("create child file");
        let hook_meta = meta.clone();
        let _hook = DanglingSnapshotHookGuard::arm(Box::new(move || {
            hook_meta
                .remove_entry(parent.ino, b"child")
                .expect("remove snapshotted child binding");
            hook_meta
                .remove_attr(child.ino)
                .expect("remove snapshotted child inode");
        }));

        rt.block_on(vfs.rmdir_inner(ROOT_INO, b"parent"))
            .expect("rmdir should retry after the snapshotted child disappears");
        assert!(RMDIR_AFTER_DANGLING_SNAPSHOT_HOOK.with(|slot| slot.borrow().is_none()));
        assert!(matches!(
            meta.get_attr(parent.ino),
            Err(MetaError::InodeNotFound(found)) if found == parent.ino
        ));
    }
}
