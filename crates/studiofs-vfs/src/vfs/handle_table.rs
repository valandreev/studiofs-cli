use crate::access::AccessClass;
use parking_lot::{Mutex, RwLock};
use std::collections::{HashMap, HashSet};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use studiofs_meta::types::{Ino, InodeAttr};

use super::{OpenFile, OpenFlags, ReadAheadOwner, ReadAheadToken};

#[derive(Debug, Default)]
struct HandleCounts {
    open: u32,
    write: u32,
    releasing: usize,
}

/// Keeps the inode owned while a last close waits for its Release session.
/// Reopening and closing again can leave multiple releases outstanding.
pub(super) struct LastRelease {
    handles: Arc<RwLock<HandleTableData>>,
    ino: Ino,
}

impl Drop for LastRelease {
    fn drop(&mut self) {
        let mut handles = self.handles.write();
        let Some(counts) = handles.counts.get_mut(&self.ino) else {
            return;
        };
        counts.releasing = counts.releasing.saturating_sub(1);
        if counts.open == 0 && counts.releasing == 0 {
            handles.counts.remove(&self.ino);
        }
    }
}

#[derive(Debug, Default)]
struct HandleTableData {
    handles: HashMap<u64, OpenFile>,
    handles_by_inode: HashMap<Ino, HashSet<u64>>,
    /// Retained until both open handles and last-handle releases are gone.
    counts: HashMap<Ino, HandleCounts>,
    /// Inodes with an O_TRUNC open admitted but not yet registered as a handle.
    pending_truncate_opens: HashMap<Ino, u32>,
}

/// Per-VFS handle table tracking all open file descriptors.
pub(super) struct HandleTable {
    /// Monotonically increasing file handle counter. Zero is reserved for
    /// bridge callbacks that use `fh == 0` as "no VFS handle".
    next_fh: AtomicU64,
    /// Serializes scratch cleanup with final handle admission.
    pub(super) scratch_cleanup_epoch: RwLock<u64>,
    /// All open handles: fh -> OpenFile.
    handles: Arc<RwLock<HandleTableData>>,
    /// Inodes that were unlinked while still open (deferred deletion).
    orphans: Mutex<HashSet<Ino>>,
    /// Signalled after each close updates the counts. A waiter must arm
    /// (`notified()` + `enable()`) before it reads the count it waits on.
    pub(super) closed: tokio::sync::Notify,
}

/// Keeps scratch cleanup from removing an inode while an O_TRUNC open is
/// applying its truncate and registering its real handle.
pub(super) struct PendingTruncateOpen<'a> {
    table: &'a HandleTable,
    ino: Ino,
}

impl Drop for PendingTruncateOpen<'_> {
    fn drop(&mut self) {
        let mut handles = self.table.handles.write();
        let count = handles
            .pending_truncate_opens
            .get_mut(&self.ino)
            .expect("pending truncate open must remain registered");
        *count -= 1;
        if *count == 0 {
            handles.pending_truncate_opens.remove(&self.ino);
        }
    }
}

impl HandleTable {
    pub(super) fn new() -> Self {
        Self {
            next_fh: AtomicU64::new(1),
            scratch_cleanup_epoch: RwLock::new(0),
            handles: Arc::default(),
            orphans: Mutex::new(HashSet::new()),
            closed: tokio::sync::Notify::new(),
        }
    }

    /// Admit an O_TRUNC open before its side effect. The epoch read lock makes
    /// this registration atomic with scratch cleanup's open-count check.
    pub(super) fn admit_pending_truncate_open(&self, ino: Ino) -> PendingTruncateOpen<'_> {
        let _admission = self.scratch_cleanup_epoch.read();
        let mut handles = self.handles.write();
        *handles.pending_truncate_opens.entry(ino).or_default() += 1;
        PendingTruncateOpen { table: self, ino }
    }

    /// Allocate a new file handle and register it.
    pub(super) fn open(
        &self,
        ino: Ino,
        flags: OpenFlags,
        open_attr: Option<InodeAttr>,
        active_open_overlay: bool,
    ) -> OpenFile {
        self.open_with_writer_transition(ino, flags, open_attr, active_open_overlay)
            .0
    }

    /// Open a handle and report whether it starts a new writer epoch.
    pub(super) fn open_with_writer_transition(
        &self,
        ino: Ino,
        flags: OpenFlags,
        open_attr: Option<InodeAttr>,
        active_open_overlay: bool,
    ) -> (OpenFile, bool) {
        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
        let open_file = OpenFile::new(fh, ino, flags, open_attr, active_open_overlay);
        let mut handles = self.handles.write();
        handles.handles.insert(fh, open_file.clone());
        handles.handles_by_inode.entry(ino).or_default().insert(fh);
        let counts_for_inode = handles.counts.entry(ino).or_default();
        counts_for_inode.open = counts_for_inode.open.saturating_add(1);
        let starts_writer_epoch = flags.allows_write() && counts_for_inode.write == 0;
        if flags.allows_write() {
            counts_for_inode.write = counts_for_inode.write.saturating_add(1);
        }
        drop(handles);
        (open_file, starts_writer_epoch)
    }

    /// Look up an open file handle.
    pub(super) fn get(&self, fh: u64) -> Option<OpenFile> {
        self.handles.read().handles.get(&fh).cloned()
    }

    /// Mutate ownership only while `fh` is live in the table.
    ///
    /// The exclusive table lock is the linearization point: concurrent release
    /// or owner changes either win before this returns `Some` or observe the
    /// completed owner mutation and captured token afterwards.
    pub(super) fn set_read_ahead_owner_if_live(
        &self,
        fh: u64,
        owner: ReadAheadOwner,
    ) -> Option<(OpenFile, ReadAheadOwner, Option<ReadAheadToken>)> {
        // An exclusive table lock keeps concurrent owner changes and release
        // from interleaving between the mutation and owner-token capture.
        let handles = self.handles.write();
        let open_file = handles.handles.get(&fh)?;
        let previous = open_file.set_read_ahead_owner(owner);
        let owner_token = open_file.vfs_read_ahead_token();
        Some((open_file.clone(), previous, owner_token))
    }

    /// Refresh the attribute snapshot carried by every handle for an inode.
    pub(super) fn update_open_attrs_for_inode(&self, ino: Ino, attr: &InodeAttr) {
        let handles = self.handles.read();
        if let Some(handle_ids) = handles.handles_by_inode.get(&ino) {
            let attr = Arc::new(attr.clone());
            for fh in handle_ids {
                if let Some(open_file) = handles.handles.get(fh) {
                    open_file.set_shared_open_attr(Arc::clone(&attr));
                }
            }
        }
    }

    /// Close a file handle. Returns `(ino, remaining_open_count)`.
    #[cfg(test)]
    pub(super) fn close(&self, fh: u64) -> Option<(OpenFile, u32)> {
        self.close_with(fh, |_, _| {})
            .map(|(open_file, remaining, _, _)| (open_file, remaining))
    }

    /// Close a file handle, invoking `before_remove` while the table lock still
    /// makes the handle and its last-handle status visible.
    pub(super) fn close_with<F>(
        &self,
        fh: u64,
        before_remove: F,
    ) -> Option<(OpenFile, u32, u32, Option<LastRelease>)>
    where
        F: FnOnce(&OpenFile, u32),
    {
        let mut handles = self.handles.write();
        let open_file = handles.handles.get(&fh)?;
        let remaining = handles
            .counts
            .get(&open_file.ino)
            .expect("inode must exist in counts if handle existed")
            .open
            .saturating_sub(1);
        before_remove(open_file, remaining);
        let open_file = handles
            .handles
            .remove(&fh)
            .expect("handle must remain present while the table is locked");
        if let Some(handle_ids) = handles.handles_by_inode.get_mut(&open_file.ino) {
            handle_ids.remove(&fh);
            if handle_ids.is_empty() {
                handles.handles_by_inode.remove(&open_file.ino);
            }
        }
        let counts_for_inode = handles
            .counts
            .get_mut(&open_file.ino)
            .expect("inode must exist in counts if handle existed");
        counts_for_inode.open = counts_for_inode.open.saturating_sub(1);
        if open_file.flags.allows_write() {
            assert!(
                counts_for_inode.write > 0,
                "write-capable handle closed without write-open count"
            );
            counts_for_inode.write = counts_for_inode.write.saturating_sub(1);
        }
        let remaining_write = counts_for_inode.write;
        debug_assert_eq!(counts_for_inode.open, remaining);
        let release = (remaining == 0).then(|| {
            counts_for_inode.releasing = counts_for_inode.releasing.saturating_add(1);
            LastRelease {
                handles: Arc::clone(&self.handles),
                ino: open_file.ino,
            }
        });
        // Counts are final under the lock; a waiter re-reads them after waking.
        self.closed.notify_waiters();
        Some((open_file, remaining, remaining_write, release))
    }

    /// Only a confirmed orphan with no handle or final release can be retired.
    /// A metadata miss alone does not authorize discarding pending data.
    pub(super) fn begin_stale_cleanup(&self, ino: Ino) -> bool {
        let handles = self.handles.read();
        if handles.counts.contains_key(&ino) {
            return false;
        }
        self.take_orphan(ino)
    }

    /// The counts entry survives the last close until every LastRelease drops.
    pub(super) fn has_open_handle_or_release(&self, ino: Ino) -> bool {
        self.handles.read().counts.contains_key(&ino)
    }

    /// Get the number of open handles for an inode.
    pub(super) fn open_count(&self, ino: Ino) -> u32 {
        self.handles
            .read()
            .counts
            .get(&ino)
            .map(|counts| counts.open)
            .unwrap_or(0)
    }

    /// Get real and in-progress O_TRUNC opens while cleanup holds the epoch
    /// write lock.
    pub(super) fn cleanup_open_count(&self, ino: Ino) -> u32 {
        let handles = self.handles.read();
        handles
            .counts
            .get(&ino)
            .map(|counts| counts.open)
            .unwrap_or(0)
            .saturating_add(
                handles
                    .pending_truncate_opens
                    .get(&ino)
                    .copied()
                    .unwrap_or(0),
            )
    }

    /// Get the number of write-capable open handles for an inode.
    pub(super) fn write_open_count(&self, ino: Ino) -> u32 {
        self.handles
            .read()
            .counts
            .get(&ino)
            .map(|counts| counts.write)
            .unwrap_or(0)
    }

    pub(super) fn is_valid_writer_for_inode(&self, fh: u64, ino: Ino) -> bool {
        self.handles
            .read()
            .handles
            .get(&fh)
            .is_some_and(|open_file| open_file.ino == ino && open_file.flags.allows_write())
    }

    /// Returns true when an inode still has a mutating handle whose local view
    /// must survive namespace removal until the handle is released.
    pub(super) fn has_active_open_overlay(&self, ino: Ino) -> bool {
        let handles = self.handles.read();
        handles
            .handles_by_inode
            .get(&ino)
            .is_some_and(|handle_ids| {
                handle_ids.iter().any(|fh| {
                    handles
                        .handles
                        .get(fh)
                        .is_some_and(|open_file| open_file.active_open_overlay)
                })
            })
    }

    pub(super) fn clear_read_windows_for_inode(&self, ino: Ino) {
        let handles = self.handles.read();
        if let Some(ids) = handles.handles_by_inode.get(&ino) {
            for id in ids {
                if let Some(file) = handles.handles.get(id) {
                    file.clear_read_window();
                }
            }
        }
    }

    /// Mark an inode as orphan (unlinked while open).
    pub(super) fn mark_orphan(&self, ino: Ino) {
        self.orphans.lock().insert(ino);
    }

    /// Route a still-open inode to orphan cleanup without racing its last close.
    pub(super) fn mark_orphan_if_open(&self, ino: Ino) -> bool {
        let handles = self.handles.read();
        let is_open = handles
            .counts
            .get(&ino)
            .is_some_and(|counts| counts.open > 0);
        if is_open {
            self.orphans.lock().insert(ino);
        }
        is_open
    }

    /// Check if inode is an orphan and remove the mark. Returns true if it was.
    ///
    /// This is transient last-handle release routing, not durable cleanup-retry
    /// state; object reachability GC does not consult the handle table.
    pub(super) fn take_orphan(&self, ino: Ino) -> bool {
        self.orphans.lock().remove(&ino)
    }

    /// Return the [`AccessClass`] of every currently open file handle.
    ///
    /// Used during shutdown to drain `active_access_classes` counters for
    /// handles that were never explicitly closed via `release_fh` (e.g. the
    /// kernel unmounted the filesystem without flushing all file descriptors).
    pub(super) fn collect_open_access_classes(&self) -> Vec<AccessClass> {
        self.handles
            .read()
            .handles
            .values()
            .map(|f| f.current_access_class())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;
    use std::time::{Duration, Instant};

    #[test]
    fn handle_counts_are_stored_with_handle_table_state() {
        let ht = HandleTable::new();
        let opened = ht.open(42, OpenFlags::RDWR, None, false);

        {
            let table = ht.handles.read();
            let counts = table
                .counts
                .get(&42)
                .expect("open handle must have an inode count");
            assert_eq!(counts.open, 1);
            assert_eq!(counts.write, 1);
        }

        let (_, remaining) = ht.close(opened.fh).expect("opened handle must be closable");
        assert_eq!(remaining, 0);
        assert!(!ht.handles.read().counts.contains_key(&42));
    }

    #[test]
    fn pending_truncate_open_is_visible_to_cleanup_without_becoming_a_handle() {
        let ht = HandleTable::new();
        let pending = ht.admit_pending_truncate_open(42);

        assert_eq!(ht.open_count(42), 0);
        assert_eq!(ht.cleanup_open_count(42), 1);

        let opened = ht.open(42, OpenFlags::RDWR, None, false);
        drop(pending);
        assert_eq!(ht.cleanup_open_count(42), 1);

        let _ = ht.close(opened.fh).expect("opened handle must be closable");
        assert_eq!(ht.cleanup_open_count(42), 0);
    }

    #[test]
    fn failed_truncate_open_admission_is_removed_on_drop() {
        let ht = HandleTable::new();
        {
            let _pending = ht.admit_pending_truncate_open(42);
            assert_eq!(ht.cleanup_open_count(42), 1);
        }
        assert_eq!(ht.cleanup_open_count(42), 0);
    }

    #[test]
    fn close_with_calls_last_handle_callback_before_removing_handle() {
        let ht = HandleTable::new();
        let opened = ht.open(42, OpenFlags::RDWR, None, false);

        let closed = ht.close_with(opened.fh, |open_file, remaining| {
            assert_eq!(open_file.fh, opened.fh);
            assert_eq!(remaining, 0);
        });

        assert!(closed.is_some());
        assert!(ht.get(opened.fh).is_none());
    }

    #[test]
    fn last_release_drop_tolerates_missing_or_empty_counts() {
        let ht = HandleTable::new();
        for ino in [41, 42] {
            let file = ht.open(ino, OpenFlags::RDWR, None, false);
            let release = ht.close_with(file.fh, |_, _| {}).unwrap().3.unwrap();
            if ino == 41 {
                ht.handles.write().counts.remove(&ino);
            } else {
                ht.handles.write().counts.get_mut(&ino).unwrap().releasing = 0;
            }
            drop(release);
            ht.mark_orphan(ino);
            assert!(ht.begin_stale_cleanup(ino));
        }
    }

    #[test]
    fn last_release_count_never_wraps_to_zero() {
        let ht = HandleTable::new();
        let file = ht.open(42, OpenFlags::RDWR, None, false);
        ht.handles.write().counts.get_mut(&42).unwrap().releasing = usize::MAX;
        let release = ht.close_with(file.fh, |_, _| {}).unwrap().3.unwrap();
        assert_eq!(ht.handles.read().counts[&42].releasing, usize::MAX);
        drop(release);
        ht.mark_orphan(42);
        assert!(!ht.begin_stale_cleanup(42));
    }

    #[test]
    fn stale_cleanup_waits_for_overlapping_last_releases() {
        let ht = HandleTable::new();
        let close = || {
            let file = ht.open(42, OpenFlags::RDWR, None, false);
            ht.close_with(file.fh, |_, _| {}).unwrap().3.unwrap()
        };
        let first = close();
        let second = close();
        ht.mark_orphan(42);
        drop(second);
        assert_eq!(ht.open_count(42), 0);
        assert!(ht.has_open_handle_or_release(42));
        assert!(!ht.begin_stale_cleanup(42));
        drop(first);
        assert!(!ht.has_open_handle_or_release(42));
        assert!(ht.begin_stale_cleanup(42));
    }

    #[test]
    fn writer_lookup_and_close_count_follow_active_writer_handles() {
        let ht = HandleTable::new();
        let first = ht.open(42, OpenFlags::RDWR, None, false);
        let second = ht.open(42, OpenFlags::WRONLY, None, false);
        let reader = ht.open(42, OpenFlags::RDONLY, None, false);

        assert!(ht.is_valid_writer_for_inode(first.fh, 42));
        assert!(!ht.is_valid_writer_for_inode(reader.fh, 42));
        assert!(!ht.is_valid_writer_for_inode(first.fh, 43));
        assert!(!ht.is_valid_writer_for_inode(u64::MAX, 42));

        let (_, remaining_open, remaining_write, _) = ht
            .close_with(first.fh, |_, _| {})
            .expect("first writer must close");
        assert_eq!((remaining_open, remaining_write), (2, 1));

        let (_, remaining_open, remaining_write, _) = ht
            .close_with(second.fh, |_, _| {})
            .expect("second writer must close");
        assert_eq!((remaining_open, remaining_write), (1, 0));
        assert!(!ht.is_valid_writer_for_inode(first.fh, 42));

        let (_, remaining_open, remaining_write, _) = ht
            .close_with(reader.fh, |_, _| {})
            .expect("reader must close");
        assert_eq!((remaining_open, remaining_write), (0, 0));
    }

    #[test]
    fn concurrent_open_and_close_preserve_handle_counts() {
        for _ in 0..100 {
            let ht = Arc::new(HandleTable::new());
            let opener_ht = Arc::clone(&ht);
            let opener = thread::spawn(move || opener_ht.open(42, OpenFlags::RDWR, None, false));

            let deadline = Instant::now() + Duration::from_secs(1);
            while ht.next_fh.load(Ordering::Relaxed) <= 1 {
                assert!(
                    Instant::now() < deadline,
                    "open thread did not allocate a handle"
                );
                thread::yield_now();
            }

            let closer_ht = Arc::clone(&ht);
            let closer = thread::spawn(move || {
                loop {
                    if Instant::now() >= deadline {
                        return Err("timeout");
                    }
                    let close_result =
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            closer_ht.close(1)
                        }));
                    match close_result {
                        Ok(Some(_)) => return Ok(()),
                        Ok(None) => thread::yield_now(),
                        Err(_) => return Err("panic"),
                    }
                }
            });

            let opened = opener.join().expect("open thread must not panic");
            match closer.join() {
                Ok(Ok(())) => {}
                Ok(Err(reason)) => panic!("concurrent close failed: {reason}"),
                Err(_) => panic!("close thread must not panic"),
            }
            assert_eq!(ht.open_count(42), 0);
            assert_eq!(ht.write_open_count(42), 0);
            assert_eq!(opened.ino, 42);
        }
    }

    #[test]
    fn test_handle_table_open_close() {
        let ht = HandleTable::new();
        let fh1 = ht.open(10, OpenFlags::RDONLY, None, false);
        let fh2 = ht.open(10, OpenFlags::RDWR, None, true);
        let fh3 = ht.open(20, OpenFlags::WRONLY, None, true);

        assert_ne!(fh1.fh, fh2.fh);
        assert_ne!(fh2.fh, fh3.fh);

        assert_eq!(ht.open_count(10), 2);
        assert_eq!(ht.write_open_count(10), 1);
        assert_eq!(ht.open_count(20), 1);
        assert_eq!(ht.write_open_count(20), 1);
        assert_eq!(
            ht.handles.read().handles_by_inode.get(&10).unwrap().len(),
            2
        );
        assert_eq!(ht.open_count(99), 0);
        assert_eq!(ht.write_open_count(99), 0);
        assert!(ht.has_active_open_overlay(10));
        assert!(ht.has_active_open_overlay(20));
        assert!(!ht.has_active_open_overlay(99));

        let of1 = ht.get(fh1.fh).unwrap();
        assert_eq!(of1.ino, 10);
        assert!(of1.flags.contains(OpenFlags::RDONLY));

        let of3 = ht.get(fh3.fh).unwrap();
        assert_eq!(of3.ino, 20);

        assert!(ht.get(99999).is_none());

        let (closed1, remaining) = ht.close(fh1.fh).unwrap();
        assert_eq!(closed1.ino, 10);
        assert_eq!(remaining, 1);
        assert_eq!(ht.open_count(10), 1);
        assert_eq!(ht.write_open_count(10), 1);

        let (closed2, remaining) = ht.close(fh2.fh).unwrap();
        assert_eq!(closed2.ino, 10);
        assert_eq!(remaining, 0);
        assert_eq!(ht.open_count(10), 0);
        assert_eq!(ht.write_open_count(10), 0);
        assert!(!ht.handles.read().handles_by_inode.contains_key(&10));
        assert!(!ht.has_active_open_overlay(10));

        let (closed3, remaining) = ht.close(fh3.fh).unwrap();
        assert_eq!(closed3.ino, 20);
        assert_eq!(remaining, 0);
        assert_eq!(ht.open_count(20), 0);
        assert_eq!(ht.write_open_count(20), 0);

        assert!(ht.close(fh1.fh).is_none());
    }

    #[test]
    fn clear_read_windows_only_affects_handles_for_target_inode() {
        let ht = HandleTable::new();
        let open = |ino| {
            let file = ht.open(ino, OpenFlags::RDONLY, None, false);
            file.replace_read_window(ino, 0, bytes::Bytes::from_static(b"x"), 0);
            assert_eq!(
                file.read_window_hit(ino, 0, &mut [0], &Default::default()),
                Some(1)
            );
            file
        };
        let first = open(10);
        let second = open(10);
        let other = open(20);
        ht.clear_read_windows_for_inode(10);
        assert_eq!(
            first.read_window_hit(10, 0, &mut [0], &Default::default()),
            None
        );
        assert_eq!(
            second.read_window_hit(10, 0, &mut [0], &Default::default()),
            None
        );
        assert_eq!(
            other.read_window_hit(20, 0, &mut [0], &Default::default()),
            Some(1)
        );
    }

    #[test]
    fn test_handle_table_orphans() {
        let ht = HandleTable::new();
        let _fh = ht.open(42, OpenFlags::RDWR, None, true);

        assert!(!ht.take_orphan(42));

        ht.mark_orphan(42);

        assert!(ht.take_orphan(42));
        assert!(!ht.take_orphan(42));
    }

    #[test]
    fn append_handle_counts_as_write_capable() {
        let ht = HandleTable::new();
        let handle = ht.open(10, OpenFlags::APPEND, None, true);

        assert_eq!(ht.write_open_count(10), 1);
        ht.close(handle.fh).expect("append handle should close");
        assert_eq!(ht.write_open_count(10), 0);
    }

    #[test]
    fn read_only_append_handle_is_not_counted_as_a_writer() {
        let ht = HandleTable::new();
        let handle = ht.open(10, OpenFlags::RDONLY | OpenFlags::APPEND, None, true);

        assert_eq!(ht.write_open_count(10), 0);
        assert!(!ht.is_valid_writer_for_inode(handle.fh, 10));
        ht.close(handle.fh)
            .expect("read-only append handle should close");
        assert_eq!(ht.write_open_count(10), 0);
    }

    #[test]
    fn mark_orphan_if_open_routes_only_before_last_handle_closes() {
        let ht = HandleTable::new();
        let handle = ht.open(42, OpenFlags::RDWR, None, false);

        assert!(ht.mark_orphan_if_open(42));
        assert!(
            ht.take_orphan(42),
            "open inode should route to orphan cleanup"
        );
        ht.close(handle.fh).expect("close final handle");

        assert!(!ht.mark_orphan_if_open(42));
        assert!(
            !ht.take_orphan(42),
            "closed inode must not leave an orphan marker"
        );
    }
}
