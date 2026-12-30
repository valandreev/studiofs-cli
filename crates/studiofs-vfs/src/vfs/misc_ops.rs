use super::{
    AccessLevel, AttrReadCache, AttrReadObservation, FileSessionOperation, FileType, Ino,
    MetaError, PathByteCounts, PathSyncState, ROOT_INO, StudioVfs, VfsError, VfsResult, debug,
    warn,
};
use crate::runtime::run_local_cache_io_blocking;
use std::time::{Duration, Instant};

/// Virtual read-only extended attribute marking local-only scratch entries.
pub const SCRATCH_XATTR_NAME: &[u8] = b"user.studiofs.scratch";
const SCRATCH_XATTR_VALUE: &[u8] = b"1";

const RESERVED_XATTR_PREFIX: &[u8] = b"user.studiofs.";

impl AttrReadCache {
    fn cached_xattr_bytes(&mut self, ino: Ino, now: Instant) -> Option<PathByteCounts> {
        let &(sampled, counts) = self.xattr_bytes.get(&ino)?;
        (now.duration_since(sampled) < Duration::from_secs(1)).then_some(counts)
    }

    fn admit_xattr_bytes(
        &mut self,
        ino: Ino,
        observed: AttrReadObservation,
        counts: PathByteCounts,
        now: Instant,
    ) -> PathByteCounts {
        if observed != self.observation(ino) || observed.global_generation == u64::MAX {
            return counts;
        }
        // Concurrent misses must agree with the first probe to finish.
        if let Some(current) = self.cached_xattr_bytes(ino, now) {
            return current;
        }
        self.xattr_bytes.put(ino, (now, counts));
        counts
    }
}

impl StudioVfs {
    fn xattr_byte_counts(&self, ino: Ino) -> PathByteCounts {
        let cache = &self.state.namespace.attr_read_cache;
        let observed = {
            let mut guard = cache.lock();
            if let Some(counts) = guard.cached_xattr_bytes(ino, Instant::now()) {
                return counts;
            }
            guard.observation(ino)
        };
        // Sampling takes writer, namespace and upload locks individually.
        let counts = self.inode_byte_counts(ino);
        cache
            .lock()
            .admit_xattr_bytes(ino, observed, counts, Instant::now())
    }

    fn virtual_xattr(&self, ino: Ino, name: &[u8]) -> VfsResult<Option<Vec<u8>>> {
        let count = match name {
            SCRATCH_XATTR_NAME => {
                return Ok(self
                    .is_scratch_inode(ino)?
                    .then(|| SCRATCH_XATTR_VALUE.to_vec()));
            }
            b"user.studiofs.sync_state" => {
                let state = match self.inode_sync_status(ino).state {
                    PathSyncState::Local => "local",
                    PathSyncState::Synced => "synced",
                    PathSyncState::Error => "error",
                    PathSyncState::Unknown => "unknown",
                };
                return Ok(Some(state.as_bytes().to_vec()));
            }
            b"user.studiofs.logical_bytes" => self.xattr_byte_counts(ino).logical_bytes,
            b"user.studiofs.cached_bytes" => self.xattr_byte_counts(ino).cached_bytes,
            b"user.studiofs.pending_bytes" => self.xattr_byte_counts(ino).pending_bytes,
            // Never fall through to a stored value in the reserved namespace.
            _ => return Ok(None),
        };
        Ok(Some(count.map_or_else(
            || b"unknown".to_vec(),
            |n| n.to_string().into_bytes(),
        )))
    }

    /// Return a local metadata stamp for a negative capability lookup.
    /// Synthetic entries have no durable metadata identity.
    pub fn write_capability_observation(&self, ino: Ino) -> Option<u64> {
        if self.is_snapshot_root(ino)
            || self.is_synthesized_ignored_ino(ino)
            || self.is_runtime_stats_file_ino(ino)
        {
            return None;
        }
        self.sync_meta().local_commit_generation()
    }

    /// Get an extended attribute value.
    pub fn get_xattr(&self, ino: Ino, name: &[u8]) -> VfsResult<Option<Vec<u8>>> {
        self.reject_snapshot_root(ino)?;
        if let Err(err) = self.enforce_access(ino, AccessLevel::ReadOnly) {
            if matches!(err, VfsError::Meta(MetaError::InodeNotFound(_))) {
                return Ok(None);
            }
            return Err(err);
        }
        if name.starts_with(RESERVED_XATTR_PREFIX) {
            return self.virtual_xattr(ino, name);
        }
        if self.is_synthesized_ignored_ino(ino) {
            return Ok(None);
        }
        if self.is_scratch_inode(ino)? {
            return Ok(self.sync_meta().get_scratch_xattr(ino, name)?);
        }
        Ok(self.sync_meta().get_xattr(ino, name)?)
    }

    /// Get an extended attribute value size without returning the value bytes.
    pub fn get_xattr_size(&self, ino: Ino, name: &[u8]) -> VfsResult<Option<usize>> {
        self.reject_snapshot_root(ino)?;
        if name.starts_with(RESERVED_XATTR_PREFIX) {
            return Ok(self.get_xattr(ino, name)?.map(|value| value.len()));
        }
        if let Err(err) = self.enforce_access(ino, AccessLevel::ReadOnly) {
            if matches!(err, VfsError::Meta(MetaError::InodeNotFound(_))) {
                return Ok(None);
            }
            return Err(err);
        }
        if self.is_synthesized_ignored_ino(ino) {
            return Ok(None);
        }
        if self.is_scratch_inode(ino)? {
            return Ok(self
                .sync_meta()
                .get_scratch_xattr(ino, name)?
                .map(|value| value.len()));
        }
        Ok(self.sync_meta().get_xattr_size(ino, name)?)
    }

    /// Set an extended attribute.
    pub fn set_xattr(&self, ino: Ino, name: &[u8], value: &[u8], flags: u32) -> VfsResult<()> {
        self.reject_snapshot_root(ino)?;
        if name.starts_with(RESERVED_XATTR_PREFIX) {
            self.reject_external_mutation(ino)?;
            return Err(VfsError::ReservedXattr);
        }
        let operation = self.try_mutating_operation_admission()?;
        self.enforce_access(ino, AccessLevel::ReadWrite)?;
        if self.is_synthesized_ignored_ino(ino) {
            let ignored = self.visible_ignored_entry_snapshot(ino)?;
            if ignored.view.is_some() {
                return Err(VfsError::OperationNotSupported);
            }
            return Ok(());
        }
        if value.len() > self.max_xattr_bytes {
            return Err(VfsError::Meta(MetaError::XattrValueTooLarge {
                actual: value.len(),
                limit: self.max_xattr_bytes,
            }));
        }
        if self.is_scratch_inode(ino)? {
            return self.commit_xattr_mutation(&operation, ino, true, || {
                self.sync_meta()
                    .set_scratch_xattr_with_flags(ino, name, value, flags)
            });
        }
        self.commit_xattr_mutation(&operation, ino, false, || {
            self.sync_meta().set_xattr(ino, name, value, flags)
        })
    }

    /// Remove an extended attribute.
    pub fn remove_xattr(&self, ino: Ino, name: &[u8]) -> VfsResult<()> {
        self.reject_snapshot_root(ino)?;
        if name.starts_with(RESERVED_XATTR_PREFIX) {
            self.reject_external_mutation(ino)?;
            return Err(VfsError::ReservedXattr);
        }
        let operation = self.try_mutating_operation_admission()?;
        self.enforce_access(ino, AccessLevel::ReadWrite)?;
        if self.is_synthesized_ignored_ino(ino) {
            let ignored = self.visible_ignored_entry_snapshot(ino)?;
            if ignored.view.is_some() {
                return Err(VfsError::OperationNotSupported);
            }
            return Ok(());
        }
        if self.is_scratch_inode(ino)? {
            return self.commit_xattr_mutation(&operation, ino, true, || {
                self.sync_meta().remove_scratch_xattr(ino, name)
            });
        }
        self.commit_xattr_mutation(&operation, ino, false, || {
            self.sync_meta().remove_xattr(ino, name)
        })
    }

    /// Run an xattr mutation, whose ctime touch updates the inode row.
    fn commit_xattr_mutation(
        &self,
        operation: &MutatingOperationAdmission<'_>,
        ino: Ino,
        is_scratch: bool,
        mutate: impl FnOnce() -> Result<(), MetaError>,
    ) -> VfsResult<()> {
        if self.is_runtime_stats_file_ino(ino) {
            return Err(Self::runtime_stats_access_denied_error());
        }
        // A queued create has not committed the inode row yet.
        if !is_scratch && self.has_deferred_namespace_metadata(ino) {
            self.run_sync_future_with_admission(
                operation,
                self.drain_deferred_namespace_metadata_for_barrier(),
            )?;
        }
        if !is_scratch {
            self.ensure_no_deferred_namespace_error(ino)?;
        }
        // A flush persisting its dirty attr snapshot would overwrite the new ctime.
        let cleanup = self.file_session_cleanup(ino);
        let permit = self.run_sync_future_with_admission(operation, async {
            Ok(self
                .state
                .file_session
                .enter_op(ino, FileSessionOperation::Write)
                .await)
        })?;
        let _cleanup = cleanup.with_permit(permit);
        mutate()?;
        // getattr prefers a dirty attr, and a later flush persists it over the inode row.
        let has_dirty_attr = self.state.namespace.dirty_attrs.lock().contains_key(&ino);
        if has_dirty_attr {
            // The mutation already committed, so a failed read must not report it as failed.
            let committed_result = if is_scratch {
                self.sync_meta().get_scratch_attr(ino)
            } else {
                self.sync_meta().get_attr(ino)
            };
            match committed_result {
                Ok(committed) => {
                    if let Some(attr) = self.state.namespace.dirty_attrs.lock().get_mut(&ino) {
                        attr.ctime = committed.ctime;
                    }
                }
                Err(error) => warn!(ino, %error, "xattr ctime not copied to dirty attr"),
            }
        }
        self.invalidate_attr_read_cache([ino]);
        Ok(())
    }

    /// List all extended attribute names for an inode.
    pub fn list_xattrs(&self, ino: Ino) -> VfsResult<Vec<Vec<u8>>> {
        self.reject_snapshot_root(ino)?;
        if let Err(err) = self.enforce_access(ino, AccessLevel::ReadOnly) {
            if matches!(err, VfsError::Meta(MetaError::InodeNotFound(_))) {
                return Ok(Vec::new());
            }
            return Err(err);
        }
        if self.is_synthesized_ignored_ino(ino) {
            return Ok(Vec::new());
        }
        let mut names = if self.is_scratch_inode(ino)? {
            self.sync_meta().list_scratch_xattrs(ino)?
        } else {
            self.sync_meta().list_xattrs(ino)?
        };
        names.retain(|name| !name.starts_with(RESERVED_XATTR_PREFIX));
        Ok(names)
    }

    // Once this guard is held, the operation may finish even if shutdown starts.
    pub(super) fn try_mutating_operation_admission(
        &self,
    ) -> VfsResult<MutatingOperationAdmission<'_>> {
        let operation = self
            .state
            .shutdown
            .mutating_operation_gate
            .try_read()
            .map_err(|_| VfsError::Other("VFS is shutting down".to_string()))?;
        if self.shutdown_requested() {
            return Err(VfsError::Other("VFS is shutting down".to_string()));
        }
        let activity = self.state.sync_safety_activity.begin();
        Ok(MutatingOperationAdmission {
            _shutdown_guard: operation,
            _activity_guard: activity,
        })
    }

    pub(super) fn run_sync_future<T: Send>(
        &self,
        future: impl std::future::Future<Output = VfsResult<T>> + Send,
    ) -> VfsResult<T> {
        let operation = self.try_mutating_operation_admission()?;
        self.run_sync_future_with_admission(&operation, future)
    }

    pub(super) fn run_sync_future_with_admission<T: Send>(
        &self,
        _operation: &MutatingOperationAdmission<'_>,
        future: impl std::future::Future<Output = VfsResult<T>> + Send,
    ) -> VfsResult<T> {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            use tokio::runtime::RuntimeFlavor;
            match handle.runtime_flavor() {
                // LocalSet callers must dispatch the entire synchronous operation
                // as documented on StudioVfs.
                RuntimeFlavor::MultiThread => {
                    tokio::task::block_in_place(|| handle.block_on(future))
                }
                // Blocking tasks have an ID but no worker index. Reject the
                // scheduler (including spawned tasks) and bare block_on callers.
                RuntimeFlavor::CurrentThread
                    if tokio::runtime::worker_index().is_none()
                        && tokio::task::try_id().is_some() =>
                {
                    // A blocking task may already be inside Handle::block_on.
                    // Poll on a fresh stack and use a runtime with its own drivers
                    // even when nobody is driving the caller's scheduler.
                    static BRIDGE: std::sync::LazyLock<std::io::Result<tokio::runtime::Runtime>> =
                        std::sync::LazyLock::new(|| {
                            tokio::runtime::Builder::new_multi_thread()
                                .worker_threads(1)
                                .enable_all()
                                .build()
                        });
                    let driver = match self.state.mount_runtime.get() {
                        Some(mount) if mount.runtime_flavor() == RuntimeFlavor::MultiThread => {
                            mount
                        }
                        _ => BRIDGE
                            .as_ref()
                            .map_err(|e| std::io::Error::new(e.kind(), e.to_string()))?
                            .handle(),
                    };
                    std::thread::scope(|scope| {
                        std::thread::Builder::new()
                            .spawn_scoped(scope, move || driver.block_on(future))?
                            .join()
                            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
                    })
                }
                _ => Err(VfsError::OperationNotSupported),
            }
        } else if let Some(handle) = self.state.mount_runtime.get() {
            // Platform dispatcher threads (libfuse, macFUSE, WinFSP) run
            // outside any Tokio context; tasks the operation spawns must land
            // on the mount runtime rather than a temporary one dropped here.
            handle.block_on(future)
        } else {
            #[cfg(test)]
            self.state
                .sync_future_runtime_fallbacks
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tokio::runtime::Runtime::new()?.block_on(future)
        }
    }

    #[cfg(test)]
    pub(super) fn sync_future_runtime_fallbacks(&self) -> u64 {
        self.state
            .sync_future_runtime_fallbacks
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Reports whether `dir_ino` lies under a trash-like directory in the root.
    ///
    /// Walks directory parents to the root child and checks only that child's
    /// own bindings, so the cost tracks path depth rather than the size of the
    /// root directory.
    pub(super) fn directory_has_probable_trash_ancestor(&self, dir_ino: Ino) -> VfsResult<bool> {
        self.directory_has_root_child_ancestor(dir_ino, super::is_probable_trash_component)
    }

    /// True when `dir_ino` is, or lies below, a root child whose name matches.
    pub(super) fn directory_has_root_child_ancestor(
        &self,
        dir_ino: Ino,
        matches: impl Fn(&[u8]) -> bool,
    ) -> VfsResult<bool> {
        Ok(self.root_child_ancestor_name(dir_ino, matches)?.is_some())
    }

    /// Return the verified root child name. Status must distinguish an
    /// unresolved path from a verified name outside trash.
    pub(super) fn root_child_ancestor_name(
        &self,
        dir_ino: Ino,
        matches: impl Fn(&[u8]) -> bool,
    ) -> VfsResult<Option<Vec<u8>>> {
        let meta = self.sync_meta();
        let mut current = dir_ino;
        let mut hops = 0usize;
        // Directory `parent` is authoritative; hard links never apply to directories.
        let root_child = loop {
            if current == 0 || current == ROOT_INO || hops >= 1024 {
                return Ok(None);
            }
            let parent = match meta.get_attr(current) {
                Ok(attr) if attr.kind == FileType::Directory => attr.parent,
                Ok(_) => return Ok(None),
                Err(MetaError::InodeNotFound(_)) => return Ok(None),
                Err(err) => return Err(err.into()),
            };
            if parent == ROOT_INO {
                break current;
            }
            if parent == 0 || parent == current {
                return Ok(None);
            }
            current = parent;
            hops += 1;
        };

        // Bindings are candidates; confirm each through the merged lookup.
        for (parent, name) in meta.entry_bindings_for_inode(root_child)? {
            if parent != ROOT_INO || !matches(&name) {
                continue;
            }
            match meta.lookup(ROOT_INO, &name) {
                Ok(entry) if entry.ino == root_child && entry.kind == FileType::Directory => {
                    return Ok(Some(name));
                }
                Ok(_) | Err(MetaError::EntryNotFound { .. }) => {}
                Err(err) => return Err(err.into()),
            }
        }
        Ok(None)
    }

    /// Immediately evict a single block from every cache tier.
    ///
    /// Called by `truncate_blocks()` for each block that is removed by a
    /// truncation.
    pub(super) fn evict_block_from_caches(&self, ino: Ino, block_index: u32, object_id: u64) {
        self.clear_pending_payload(ino, block_index);
        self.remove_live_extent(ino, block_index);

        // Committed cache + L1/L2 upload cache (defer if pinned for pending upload).
        if self.cached_store.is_pinned(object_id) {
            self.state.upload.pending_evictions.lock().insert(object_id);
            debug!(
                "evict_block: deferred pinned object_id={} ino={} block={}",
                object_id, ino, block_index
            );
        } else {
            if let Err(error) = self.local_payload_backend.remove(object_id) {
                self.state.upload.pending_evictions.lock().insert(object_id);
                self.schedule_deferred_block_cache_eviction(ino, block_index, object_id);
                warn!(
                    ino,
                    block_index,
                    object_id,
                    error = %error,
                    "immediate block cache eviction failed; deferred cleanup"
                );
            }
        }
    }

    fn schedule_deferred_block_cache_eviction(&self, ino: Ino, block_index: u32, object_id: u64) {
        let local_payload_backend = self.local_payload_backend.clone();
        let state = self.state.clone();
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        self.spawn_background_cleanup_task_on(&handle, async move {
            let result = run_local_cache_io_blocking(move || {
                local_payload_backend
                    .remove(object_id)
                    .map_err(VfsError::LocalPayload)
            })
            .await;
            match result {
                Ok(((), _)) => {
                    state.upload.pending_evictions.lock().remove(&object_id);
                    debug!(
                        ino,
                        block_index, object_id, "deferred block cache eviction completed"
                    );
                }
                Err(error) => {
                    warn!(
                        ino,
                        block_index,
                        object_id,
                        error = %error,
                        "deferred block cache eviction failed; retaining pending cleanup"
                    );
                }
            }
        });
    }
}

pub(super) struct MutatingOperationAdmission<'a> {
    _shutdown_guard: tokio::sync::RwLockReadGuard<'a, ()>,
    _activity_guard: super::SyncSafetyActivityGuard,
}

#[cfg(test)]
mod virtual_xattr_tests {
    use super::*;

    #[test]
    fn concurrent_misses_share_the_first_result_until_expiry() {
        let mut cache = AttrReadCache::new(8, 4096);
        let observed = cache.observation(7);
        let now = Instant::now();
        let first = PathByteCounts::default();
        let next = PathByteCounts {
            logical_bytes: Some(42),
            ..first
        };
        cache.admit_xattr_bytes(7, observed, first, now);
        let later = now + Duration::from_millis(999);
        assert_eq!(cache.admit_xattr_bytes(7, observed, next, later), first);
        let expiry = now + Duration::from_secs(1);
        assert_eq!(cache.cached_xattr_bytes(7, expiry), None);
        assert_eq!(cache.admit_xattr_bytes(7, observed, next, expiry), next);
    }

    #[test]
    fn invalidation_rejects_inflight_samples_and_capacity_evicts_lru() {
        let mut cache = AttrReadCache::new(8, 4096);
        let now = Instant::now();
        let counts = PathByteCounts::default();
        let stale = cache.observation(1);
        cache.remove(1);
        cache.admit_xattr_bytes(1, stale, counts, now);
        assert_eq!(cache.cached_xattr_bytes(1, now), None);
        let capacity = cache.xattr_bytes.cap().get() as Ino;
        for ino in 1..=capacity {
            cache.admit_xattr_bytes(ino, cache.observation(ino), counts, now);
        }
        assert_eq!(cache.cached_xattr_bytes(1, now), Some(counts));
        let extra = capacity + 1;
        cache.admit_xattr_bytes(extra, cache.observation(extra), counts, now);
        assert_eq!(cache.cached_xattr_bytes(2, now), None);
        assert_eq!(cache.cached_xattr_bytes(1, now), Some(counts));
    }
}
