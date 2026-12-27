//! Read-only observations of one inode on this mount.
use super::*;
use VfsSyncSafetyReason as Reason;
use serde::Serialize;
use studiofs_meta::engine::{InodeSyncEvidence, PathReadSnapshot};
mod barrier;
pub(super) use barrier::BarrierRegistry;
pub use barrier::{BarrierError, BarrierOutcome, BarrierProgress, BarrierToken};
mod subtree;
pub use subtree::{DEFAULT_SUBTREE_NODE_BUDGET, SubtreeEntry, SubtreeStatus};

/// Outbound work for a single inode.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PathSyncState {
    /// Work remains on this mount, or this entry is excluded.
    Local,
    /// The sampled version has been published.
    Synced,
    /// A sticky upload error prevents completion.
    Error,
    /// Publication cannot be confirmed.
    Unknown,
}

/// A phase of outbound work or an explicit exclusion from publication.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, serde::Deserialize)]
pub enum PathSyncDetail {
    /// Scratch, ignored or trash entry.
    #[serde(rename = "local-only")]
    LocalOnly,
    /// Reuse the volume health reason codes.
    #[serde(untagged)]
    Reason(Reason),
}

/// Fresh outbound state, independent of peer catch-up.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct PathSyncStatus {
    /// Classification at sample time.
    pub state: PathSyncState,
    /// Why this inode is not confirmed synced.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<PathSyncDetail>,
}

impl PathSyncStatus {
    /// Only entries outside the shared namespace may be skipped.
    pub fn excluded_from_barrier(self) -> bool {
        self.detail == Some(PathSyncDetail::LocalOnly)
    }

    fn reason(state: PathSyncState, reason: Reason) -> Self {
        Self {
            state,
            detail: Some(PathSyncDetail::Reason(reason)),
        }
    }

    fn local(reason: Reason) -> Self {
        Self::reason(PathSyncState::Local, reason)
    }

    fn unknown() -> Self {
        Self::reason(PathSyncState::Unknown, Reason::StatusUnavailable)
    }

    fn classify(sample: Option<&InodeSyncEvidence>, healthy: bool) -> Self {
        let Some(sample) = sample else {
            return Self::unknown();
        };
        let attr = &sample.attr;
        let mut consistent = true;
        if attr.kind == FileType::RegularFile {
            use InodeLifecycleState as State;
            match sample.lifecycle.as_ref().map(|row| row.state) {
                Some(State::LocalOnly) => return Self::local(Reason::PendingWrites),
                Some(State::Uploading) => return Self::local(Reason::Uploading),
                Some(State::PublishReady) => return Self::local(Reason::PublishingMetadata),
                Some(State::DeletedBeforePublish) => return Self::unknown(),
                Some(State::Published) | None => {}
            }
            if attr.is_unpublished_empty_draft() {
                return Self::local(Reason::PendingWrites);
            }
            if sample.content_ack_pending {
                return Self::local(Reason::PublishingMetadata);
            }
            consistent = sample.lifecycle.as_ref().is_some_and(|row| {
                row.ino == attr.ino
                    && row.has_published_base
                    && !row.local_view_differs_from_published()
                    && row.local_content_epoch == attr.content_epoch
                    && row.local_visible_size == attr.size
                    && attr.content_epoch == attr.committed_content_epoch
                    && attr.size == attr.committed_size
                    && attr.upload_state == MetaUploadState::Ready
            });
        }
        if sample.metadata_pending {
            return Self::local(Reason::MetadataSyncPending);
        }
        if !consistent || !healthy || sample.shared_generation.is_none() {
            return Self::unknown();
        }
        Self {
            state: PathSyncState::Synced,
            detail: None,
        }
    }
}

impl StudioVfs {
    /// Observe one inode without requesting a flush or a file session.
    pub fn inode_sync_status(&self, ino: Ino) -> PathSyncStatus {
        self.observe_inode(ino, None).status()
    }

    fn inode_in_probable_trash(&self, attr: &InodeAttr) -> VfsResult<Option<bool>> {
        let directory_in_trash = |dir| {
            if dir == ROOT_INO {
                return Ok(Some(false));
            }
            self.root_child_ancestor_name(dir, |_| true)
                .map(|name| name.map(|name| is_probable_trash_component(&name)))
        };
        if attr.kind == FileType::Directory {
            return directory_in_trash(attr.ino);
        }
        // File parent attributes can be stale after rename. Exclude an inode
        // only if every live binding is under a verified trash root.
        let meta = self.sync_meta();
        let mut found = false;
        for (parent, name) in meta.entry_bindings_for_inode(attr.ino)? {
            match meta.lookup(parent, &name) {
                Ok(entry) if entry.ino == attr.ino => found = true,
                Ok(_) | Err(MetaError::EntryNotFound { .. }) => continue,
                Err(err) => return Err(err.into()),
            }
            match directory_in_trash(parent)? {
                Some(true) => {}
                other => return Ok(other),
            }
        }
        Ok(found.then_some(true))
    }

    // Follow handoffs from the writer through local stage, namespace and upload.
    // Each observation releases its guard before looking at another owner.
    // The tier walker already checked the selected path for excluded roots.
    pub(super) fn tier_sync_state(&self, ino: Ino) -> PathSyncState {
        self.observe_in_view(ino, None, None, false).status().state
    }

    fn observe_inode(&self, ino: Ino, pending: Option<&mut PendingBytes>) -> Observation {
        self.observe_in_view(ino, pending, None, true)
    }

    fn observe_in_view(
        &self,
        ino: Ino,
        mut pending: Option<&mut PendingBytes>,
        view: Option<&dyn PathReadSnapshot>,
        check_ancestry: bool,
    ) -> Observation {
        let meta = self.sync_meta();
        let mut healthy = self.sync_status().lifecycle == PgSyncLifecycle::Live;
        let token = self.attr_read_observation(ino);
        let writer_dirty = if let Some(bytes) = pending.as_deref_mut() {
            bytes.token = token;
            bytes.writer = self.state.writer_stack.pending_writer_bytes(ino);
            bytes.buffered = bytes.writer.map(|n| n as u64);
            self.collect_dirty_bytes(ino, bytes);
            bytes.writer != Some(0)
        } else {
            self.state.writer_stack.has_unsettled_writers(ino)
        };
        let dirty = writer_dirty || self.has_pending_local_dirty_payloads_for_inode(ino);
        let dirty_attr = self.peek_dirty_attr(ino);
        let (deferred, namespace_pending) = {
            let ns = self.state.namespace.deferred.inner.lock();
            (
                ns.attrs.get(&ino).cloned(),
                ns.pending_inodes.contains_key(&ino) || ns.parent_updates.contains_key(&ino),
            )
        };
        let sample = match view {
            Some(view) => view.evidence(ino, pending.is_some()),
            None => meta.inode_sync_evidence(ino, pending.is_some()),
        }
        .ok();
        let uploading = if let Some(bytes) = pending {
            let queue = self.pending_uploads_snapshot_for_inode(ino);
            for op in &queue {
                bytes.object(op.object_id, op.payload_len);
            }
            !queue.is_empty()
        } else {
            self.inode_has_pending_uploads(ino)
        };
        let publishing = self
            .state
            .upload
            .pending_epoch_finalizations
            .lock()
            .range((ino, 0)..=(ino, u64::MAX))
            .next()
            .is_some();
        let failed = self
            .state
            .upload
            .upload_sticky_errors
            .lock()
            .contains_key(&ino);
        let ignored = self.ignored_entry_attr(ino);
        let excluded = sample.as_ref().is_some_and(|s| s.scratch) || ignored.is_some();
        let dirty = dirty || dirty_attr.is_some();
        let namespace_pending = namespace_pending || deferred.is_some();
        let attr = ignored
            .or(dirty_attr)
            .or(deferred)
            .or_else(|| sample.as_ref().map(|s| s.attr.clone()));
        // A subtree walk prunes trash at its captured root component. A later
        // live rename must not exempt a previously tracked descendant.
        let trash = if let Some(attr) = attr.as_ref().filter(|_| check_ancestry && !excluded) {
            match self.inode_in_probable_trash(attr) {
                Ok(Some(trash)) => trash,
                Ok(None) | Err(_) => {
                    healthy = false;
                    false
                }
            }
        } else {
            false
        };
        let stable = token == self.attr_read_observation(ino);
        healthy &= stable;
        healthy &= self.sync_status().lifecycle == PgSyncLifecycle::Live
            && !self.shutdown_requested()
            && !self
                .state
                .local_dirty
                .overlay_metadata_degraded
                .load(Ordering::Acquire)
            && !self
                .state
                .namespace
                .deferred
                .degraded
                .load(Ordering::Acquire);
        let local_status = if excluded || (trash && stable) {
            Some(PathSyncStatus {
                state: PathSyncState::Local,
                detail: Some(PathSyncDetail::LocalOnly),
            })
        } else if failed {
            Some(PathSyncStatus::reason(
                PathSyncState::Error,
                Reason::SyncFailed,
            ))
        } else if dirty {
            Some(PathSyncStatus::local(Reason::PendingWrites))
        } else if uploading {
            Some(PathSyncStatus::local(Reason::Uploading))
        } else if publishing {
            Some(PathSyncStatus::local(Reason::PublishingMetadata))
        } else if namespace_pending {
            Some(PathSyncStatus::local(Reason::MetadataSyncPending))
        } else {
            None
        };
        Observation {
            local_status,
            healthy,
            attr,
            sample,
        }
    }
}

struct Observation {
    local_status: Option<PathSyncStatus>,
    healthy: bool,
    attr: Option<InodeAttr>,
    sample: Option<InodeSyncEvidence>,
}

impl Observation {
    fn status(&self) -> PathSyncStatus {
        self.local_status
            .unwrap_or_else(|| PathSyncStatus::classify(self.sample.as_ref(), self.healthy))
    }
}

/// Per-inode quantities. A missing value means the amount is unknown.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct PathByteCounts {
    /// Locally visible file size.
    pub logical_bytes: Option<u64>,
    /// Bytes still awaiting upload or publication.
    pub pending_bytes: Option<u64>,
    /// Whole resident payload objects, including packed objects.
    pub cached_bytes: Option<u64>,
    /// Residency counts physical objects.
    pub cached_bytes_granularity: CacheGranularity,
}

/// Unit of cache accounting.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheGranularity {
    /// A shared object counts once in full for each referencing inode.
    #[default]
    Object,
}
/// Object IDs can appear in stage, queue and overlay simultaneously. A zero
/// queue length is a missing measurement, never an empty upload.
#[derive(Default)]
pub(super) struct PendingBytes {
    token: AttrReadObservation,
    writer: Option<usize>,
    pub(super) buffered: Option<u64>,
    objects: HashMap<u64, u64>,
}

impl PendingBytes {
    pub(super) fn object(&mut self, id: u64, len: u64) {
        let current = self.objects.entry(id).or_insert(len);
        if *current == 0 {
            *current = len;
        } else if len != 0 && *current != len {
            self.buffered = None;
        }
    }
}

impl StudioVfs {
    /// Inspect one inode's local counters without reading any payload data.
    pub fn inode_byte_counts(&self, ino: Ino) -> PathByteCounts {
        let mut pending = PendingBytes::default();
        let observation = self.observe_inode(ino, Some(&mut pending));
        self.count_inode_bytes(observation, pending)
    }

    fn count_inode_bytes(
        &self,
        mut observation: Observation,
        mut pending: PendingBytes,
    ) -> PathByteCounts {
        let Some(attr) = observation.attr.as_ref() else {
            return PathByteCounts::default();
        };
        if attr.kind != FileType::RegularFile {
            return PathByteCounts {
                logical_bytes: Some(0),
                pending_bytes: Some(0),
                cached_bytes: Some(0),
                ..Default::default()
            };
        }

        let mut counts = PathByteCounts {
            logical_bytes: Some(attr.size),
            ..Default::default()
        };
        let excluded = observation.status().excluded_from_barrier();
        if excluded {
            counts.pending_bytes = Some(0);
        }
        let Some(objects) = observation
            .sample
            .as_mut()
            .and_then(|sample| sample.objects.take())
        else {
            return counts;
        };
        for id in objects.unpublished {
            pending.object(id, 0);
        }
        let mut cached = Some(0u64);
        let mut total = pending.buffered;
        // Look up each object once, even when a queued object is already
        // visible in the overlay or a packed object backs several spans.
        for id in objects.visible {
            let resident = match self.local_payload_backend.try_object_stats(id) {
                Ok(stats) => stats.map(|s| s.payload_len),
                Err(_) => {
                    cached = None;
                    None
                }
            };
            cached = cached.and_then(|n| n.checked_add(resident.unwrap_or(0)));
            if let Some(len) = pending.objects.remove(&id) {
                total = add_payload(total, len, resident);
            }
        }
        counts.cached_bytes = cached;
        if !excluded {
            for (id, len) in pending.objects {
                let resident = if len == 0 {
                    self.local_payload_backend
                        .try_object_stats(id)
                        .ok()
                        .flatten()
                        .map(|stats| stats.payload_len)
                } else {
                    None
                };
                total = add_payload(total, len, resident);
            }
            // Recheck after sampling all downstream owners. A drain and a
            // new write may leave the same byte count on different pages.
            if self.state.writer_stack.pending_writer_bytes(attr.ino) == pending.writer
                && pending.token == self.attr_read_observation(attr.ino)
            {
                counts.pending_bytes = observation.confirm_pending(total);
            }
        }
        counts
    }
}

fn add_payload(total: Option<u64>, len: u64, resident: Option<u64>) -> Option<u64> {
    let length = if len == 0 {
        resident.filter(|n| *n != 0)?
    } else {
        len
    };
    total?.checked_add(length)
}

impl Observation {
    fn confirm_pending(&self, total: Option<u64>) -> Option<u64> {
        let sample = self.sample.as_ref()?;
        let row = sample.lifecycle.as_ref()?;
        if sample.content_ack_pending
            && row.state == InodeLifecycleState::Published
            && row.local_visible_size != 0
        {
            // Local finalization has already removed the overlay. The base graph
            // also contains unchanged objects, so it cannot give an exact delta.
            return None;
        }
        if total == Some(0)
            && self.status().detail == Some(PathSyncDetail::Reason(Reason::PendingWrites))
            && !(sample.attr.is_unpublished_empty_draft()
                && self.attr.as_ref()?.is_unpublished_empty_draft())
        {
            return None;
        }
        if total == Some(0)
            && (matches!(
                self.status().state,
                PathSyncState::Unknown | PathSyncState::Error
            ) || matches!(
                row.state,
                InodeLifecycleState::Uploading | InodeLifecycleState::DeletedBeforePublish
            ) || (row.state == InodeLifecycleState::LocalOnly && row.local_visible_size != 0))
        {
            return None;
        }
        total
    }
}

#[cfg(test)]
mod tests;
