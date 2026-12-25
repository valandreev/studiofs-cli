use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::Ordering;

use super::file_session::FileSessionOperation;
use super::overlay::{
    ExtentRecordId, ObjectUploadGeometry, PendingUploadCatalog, PendingUploadKey,
    pending_upload_key,
};
use super::{PendingUpload, StudioVfs, VfsResult, ZEROIO_REPLAY_EVENT_SAMPLE_LIMIT};
use studiofs_cache::local::{LocalPayloadLifecycleState, LocalPayloadOrigin};
use studiofs_meta::schema::{
    DEFAULT_CHUNK_SIZE, UploadState as MetaUploadState, chunk_start_offset,
};
use studiofs_meta::types::{FileType, Ino, InodeAttr, block_index_from_offset};
use studiofs_meta::{MetaError, OrphanInodeFinalization};
use tracing::{debug, info, warn};

pub(super) struct StartupReplayCoordinator<'a> {
    vfs: &'a StudioVfs,
    pending_catalog: PendingUploadCatalog,
    dirty_set: HashSet<u64>,
    recovered_dirty_object_ids: HashSet<u64>,
    recovered_dirty_object_bytes: HashMap<u64, u64>,
    quarantined_inodes: HashSet<Ino>,
    quarantined_object_ids: HashSet<u64>,
    removed_orphan_dirty_object_ids: HashSet<u64>,
    replay_ops: Vec<studiofs_cache::UploadOp>,
    live_extents: HashMap<(Ino, u32), ExtentRecordId>,
    pending_epoch_finalizations: Vec<(Ino, u64)>,
    seen_replay_inodes: HashSet<Ino>,
    valid_pending_uploads: HashSet<PendingUploadKey>,
    stale_pending_uploads: HashMap<PendingUploadKey, PendingUpload>,
    lost_unpublished_upload_inodes: HashSet<Ino>,
    live_zero_size_unpublished_inodes: HashSet<Ino>,
    recovered_after_unclean_shutdown: bool,
    landing_recovery_inodes: Option<HashSet<Ino>>,
    restored_live_extents: usize,
    replay_failures: u64,
    orphan_dirty_payloads_removed: u64,
    unreferenced_local_payloads_removed: u64,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct StartupGraphObject {
    pub(super) block_index: u32,
    pub(super) object_id: u64,
    pub(super) payload_len: u64,
    pub(super) absolute_offset: u64,
    pub(super) file_mapping: Option<studiofs_cache::ObjectFileMapping>,
}

impl StartupGraphObject {
    pub(super) fn upload_op(&self, ino: Ino, content_epoch: u64) -> studiofs_cache::UploadOp {
        (
            ino,
            self.absolute_offset,
            self.file_mapping,
            self.object_id,
            content_epoch,
            self.payload_len,
        )
    }

    pub(super) fn live_extent(&self, ino: Ino, content_epoch: u64) -> (Ino, u32, u64, u64) {
        (ino, self.block_index, self.object_id, content_epoch)
    }
}

impl<'a> StartupReplayCoordinator<'a> {
    pub(super) fn new(
        vfs: &'a StudioVfs,
        pending_uploads: &[PendingUpload],
        recovered_after_unclean_shutdown: bool,
        landing_recovery_inodes: Option<HashSet<Ino>>,
    ) -> Self {
        Self {
            vfs,
            pending_catalog: PendingUploadCatalog::from_ops(pending_uploads.iter().cloned()),
            dirty_set: vfs
                .local_payload_backend
                .dirty_object_ids()
                .into_iter()
                .collect(),
            recovered_dirty_object_ids: HashSet::new(),
            recovered_dirty_object_bytes: HashMap::new(),
            quarantined_inodes: HashSet::new(),
            quarantined_object_ids: HashSet::new(),
            removed_orphan_dirty_object_ids: HashSet::new(),
            replay_ops: Vec::new(),
            live_extents: HashMap::new(),
            pending_epoch_finalizations: Vec::new(),
            seen_replay_inodes: HashSet::new(),
            valid_pending_uploads: HashSet::new(),
            stale_pending_uploads: HashMap::new(),
            lost_unpublished_upload_inodes: HashSet::new(),
            live_zero_size_unpublished_inodes: HashSet::new(),
            recovered_after_unclean_shutdown,
            landing_recovery_inodes,
            restored_live_extents: 0,
            replay_failures: 0,
            orphan_dirty_payloads_removed: 0,
            unreferenced_local_payloads_removed: 0,
        }
    }

    pub(super) fn run(mut self, attrs: &[InodeAttr]) {
        for attr in attrs {
            self.process_attr(attr);
        }
        self.finish();
    }

    fn process_attr(&mut self, attr: &InodeAttr) {
        let ino = attr.ino;
        if self.should_remove_unpublished_regular_inode(attr) {
            self.lost_unpublished_upload_inodes.insert(ino);
            return;
        }
        let needs_finalization = StudioVfs::needs_epoch_finalization(attr);
        let has_pending_uploads = self.pending_catalog.has_inode(ino);
        if has_pending_uploads {
            self.seen_replay_inodes.insert(ino);
        }
        let is_live_zero_size_unpublished_draft = Self::is_live_zero_size_unpublished_draft(attr);
        let has_landing_recovery = self
            .landing_recovery_inodes
            .as_ref()
            .is_some_and(|inodes| inodes.contains(&ino));
        if is_live_zero_size_unpublished_draft && !has_landing_recovery {
            self.live_zero_size_unpublished_inodes.insert(ino);
        }
        if !self.needs_scan(attr) && !has_pending_uploads {
            return;
        }

        let graph_objects = match self.regular_file_graph_objects(attr) {
            Ok(graph_objects) => graph_objects,
            Err(error) => {
                self.replay_failures = self.replay_failures.saturating_add(1);
                warn!(
                    ino,
                    error = %error,
                    "failed to enumerate regular-file graph during startup recovery"
                );
                return;
            }
        };

        if has_pending_uploads {
            self.classify_pending_uploads_for_attr(attr, graph_objects.as_slice());
        }

        if graph_objects.is_empty() && is_live_zero_size_unpublished_draft {
            return;
        }

        if self.has_dirty_or_recovered_objects() || needs_finalization {
            for graph_object in &graph_objects {
                self.record_recovered_graph_object_if_local(ino, graph_object, attr.content_epoch);
            }
        }

        if needs_finalization {
            self.mark_uploaded_overlay_objects(ino, attr.content_epoch, graph_objects.as_slice());
            self.record_epoch_finalization(ino, attr.content_epoch, graph_objects.as_slice());
        }
    }

    fn is_lost_unpublished_regular_upload(attr: &InodeAttr) -> bool {
        attr.nlink == 0
            && attr.kind == FileType::RegularFile
            && attr.upload_state != MetaUploadState::Ready
            && attr.committed_size == 0
            && attr.committed_content_epoch == 0
    }

    fn should_remove_unpublished_regular_inode(&self, attr: &InodeAttr) -> bool {
        (Self::is_lost_unpublished_regular_upload(attr) && self.vfs.confirmed_unbound(attr.ino))
            || (self.recovered_after_unclean_shutdown
                && Self::is_unpublished_empty_writer_intent(attr)
                && attr.nlink == 1
                && self
                    .landing_recovery_inodes
                    .as_ref()
                    .is_some_and(|inodes| !inodes.contains(&attr.ino)))
    }

    fn is_unpublished_empty_writer_intent(attr: &InodeAttr) -> bool {
        attr.kind == FileType::RegularFile
            && attr.upload_state == MetaUploadState::Uploading
            && attr.size == 0
            && attr.committed_size == 0
            && attr.content_epoch > attr.committed_content_epoch
            && attr.committed_content_epoch == 0
    }

    fn is_live_zero_size_unpublished_draft(attr: &InodeAttr) -> bool {
        attr.nlink > 0
            && attr.kind == FileType::RegularFile
            && attr.upload_state != MetaUploadState::Ready
            && attr.size == 0
            && attr.committed_size == 0
            && attr.content_epoch == 0
            && attr.committed_content_epoch == 0
    }

    fn classify_pending_uploads_for_attr(
        &mut self,
        attr: &InodeAttr,
        graph_objects: &[StartupGraphObject],
    ) {
        let current_graph_objects: HashSet<_> = graph_objects
            .iter()
            .map(|graph_object| (graph_object.absolute_offset, graph_object.object_id))
            .collect();
        let covered_block_indices: HashSet<_> = graph_objects
            .iter()
            .map(|graph_object| graph_object.block_index)
            .collect();

        for op in self.pending_catalog.ops_for_inode(attr.ino) {
            let key = pending_upload_key(op);
            let block_index = block_index_from_offset(op.offset, self.vfs.block_size);
            let metadata_covers_pending_block = covered_block_indices.contains(&block_index);
            let recovers_interrupted_metadata_commit = !metadata_covers_pending_block
                && op.offset < attr.size
                && self.vfs.local_payload_backend.contains(op.object_id);
            let is_live = attr.upload_state != MetaUploadState::Ready
                && op.content_epoch == attr.content_epoch
                && (current_graph_objects.contains(&(op.offset, op.object_id))
                    || recovers_interrupted_metadata_commit);
            if is_live {
                if recovers_interrupted_metadata_commit && self.dirty_set.remove(&op.object_id) {
                    self.recovered_dirty_object_ids.insert(op.object_id);
                }
                self.valid_pending_uploads.insert(key);
                self.stale_pending_uploads.remove(&key);
            } else if !self.valid_pending_uploads.contains(&key) {
                self.stale_pending_uploads.insert(key, op.clone());
            }
        }
    }

    fn regular_file_graph_objects(&self, attr: &InodeAttr) -> VfsResult<Vec<StartupGraphObject>> {
        self.vfs.regular_file_graph_objects(attr)
    }
}

impl StudioVfs {
    pub(super) fn regular_file_graph_objects(
        &self,
        attr: &InodeAttr,
    ) -> VfsResult<Vec<StartupGraphObject>> {
        if attr.size == 0 {
            return Ok(Vec::new());
        }
        let spans = self
            .sync_meta()
            .lookup_regular_file_stored_slices(attr.ino, 0, attr.size)?;
        let mut objects = Vec::new();
        let mut geometries = HashMap::<u64, ObjectUploadGeometry>::new();
        for span in spans {
            let Some(block) = span.payload else {
                continue;
            };
            let chunk_base = chunk_start_offset(span.chunk_id, DEFAULT_CHUNK_SIZE);
            let absolute_offset = chunk_base.saturating_add(span.range.start as u64);
            let geometry = ObjectUploadGeometry::new(absolute_offset, block.offset, block.length);
            geometries
                .entry(block.object_id)
                .and_modify(|current| current.include(geometry))
                .or_insert(geometry);
            objects.push(StartupGraphObject {
                block_index: block_index_from_offset(absolute_offset, self.block_size),
                object_id: block.object_id,
                payload_len: u64::from(block.offset).saturating_add(u64::from(block.length)),
                absolute_offset,
                file_mapping: None,
            });
        }
        for (object_id, geometry) in &mut geometries {
            let payload_len = self
                .local_payload_backend
                .object_stats(*object_id)
                .map(|stats| stats.payload_len);
            geometry.payload_len = payload_len.unwrap_or(geometry.payload_len);
        }
        for object in &mut objects {
            let geometry = &geometries[&object.object_id];
            object.file_mapping = geometry.file_mapping();
            object.payload_len = geometry.payload_len;
        }
        Ok(objects)
    }

    fn is_unsubmitted_promoted_payload(&self, object_id: u64) -> bool {
        // A tracked graph can commit before the uploader changes the cache origin.
        self.local_payload_backend
            .object_stats(object_id)
            .is_some_and(|stats| stats.origin == LocalPayloadOrigin::Scratch)
    }
}

impl StartupReplayCoordinator<'_> {
    fn needs_scan(&self, attr: &InodeAttr) -> bool {
        !self.dirty_set.is_empty()
            || !self.recovered_dirty_object_ids.is_empty()
            || StudioVfs::needs_epoch_finalization(attr)
    }

    fn has_dirty_or_recovered_objects(&self) -> bool {
        !self.dirty_set.is_empty() || !self.recovered_dirty_object_ids.is_empty()
    }

    fn take_dirty_object(&mut self, object_id: u64) -> bool {
        self.dirty_set.remove(&object_id)
    }

    fn discard_quarantined_dirty_objects(&mut self) {
        if self.quarantined_object_ids.is_empty() {
            return;
        }
        self.dirty_set
            .retain(|object_id| !self.quarantined_object_ids.contains(object_id));
    }

    fn record_replayed_graph_object(
        &mut self,
        ino: Ino,
        graph_object: &StartupGraphObject,
        content_epoch: u64,
    ) {
        self.replay_ops
            .push(graph_object.upload_op(ino, content_epoch));
        self.record_live_extent(
            ino,
            graph_object.block_index,
            graph_object.object_id,
            content_epoch,
        );
        self.restored_live_extents = self.restored_live_extents.saturating_add(1);
    }

    fn record_recovered_graph_object_if_local(
        &mut self,
        ino: Ino,
        graph_object: &StartupGraphObject,
        content_epoch: u64,
    ) {
        if self.take_dirty_object(graph_object.object_id)
            || (!self
                .recovered_dirty_object_ids
                .contains(&graph_object.object_id)
                && self
                    .vfs
                    .is_unsubmitted_promoted_payload(graph_object.object_id))
        {
            self.recovered_dirty_object_ids
                .insert(graph_object.object_id);
            self.record_recovered_object_bytes(graph_object);
            self.record_replayed_graph_object(ino, graph_object, content_epoch);
        } else if self
            .recovered_dirty_object_ids
            .contains(&graph_object.object_id)
        {
            self.record_recovered_object_bytes(graph_object);
            self.record_recovered_live_extent(ino, graph_object, content_epoch);
        }
    }

    fn record_recovered_object_bytes(&mut self, graph_object: &StartupGraphObject) {
        self.recovered_dirty_object_bytes
            .entry(graph_object.object_id)
            .and_modify(|current| *current = (*current).max(graph_object.payload_len))
            .or_insert(graph_object.payload_len);
    }

    fn record_recovered_live_extent(
        &mut self,
        ino: Ino,
        graph_object: &StartupGraphObject,
        content_epoch: u64,
    ) {
        self.record_live_extent(
            ino,
            graph_object.block_index,
            graph_object.object_id,
            content_epoch,
        );
        self.restored_live_extents = self.restored_live_extents.saturating_add(1);
    }

    fn mark_uploaded_overlay_objects(
        &mut self,
        ino: Ino,
        content_epoch: u64,
        graph_objects: &[StartupGraphObject],
    ) {
        let uploaded_object_ids: Vec<_> = graph_objects
            .iter()
            .filter(|graph_object| {
                !self
                    .vfs
                    .is_unsubmitted_promoted_payload(graph_object.object_id)
                    && self
                        .vfs
                        .local_payload_backend
                        .lifecycle_state(graph_object.object_id)
                        == LocalPayloadLifecycleState::Uploaded
            })
            .map(|graph_object| graph_object.object_id)
            .collect();
        if uploaded_object_ids.is_empty() {
            return;
        }

        match self
            .vfs
            .sync_meta()
            .mark_regular_file_overlay_objects_uploaded_if_match(
                ino,
                content_epoch,
                uploaded_object_ids.as_slice(),
            ) {
            Ok(marked_object_ids) if !marked_object_ids.is_empty() => {
                info!(
                    ino,
                    content_epoch,
                    uploaded_overlay_objects = marked_object_ids.len(),
                    "startup recovery restored uploaded overlay metadata"
                );
            }
            Ok(_) => {}
            Err(error) => {
                self.replay_failures = self.replay_failures.saturating_add(1);
                warn!(
                    ino,
                    content_epoch,
                    error = %error,
                    "startup recovery failed to restore uploaded overlay metadata"
                );
            }
        }
    }

    fn record_epoch_finalization(
        &mut self,
        ino: Ino,
        content_epoch: u64,
        graph_objects: &[StartupGraphObject],
    ) {
        for graph_object in graph_objects {
            self.record_live_extent(
                ino,
                graph_object.block_index,
                graph_object.object_id,
                content_epoch,
            );
        }
        self.pending_epoch_finalizations.push((ino, content_epoch));
    }

    fn merge_pending_live_extents(&mut self) {
        let live_extents = self.pending_catalog.live_extents(
            self.vfs.block_size,
            &self.quarantined_inodes,
            &self.valid_pending_uploads,
        );
        for (ino, block_index, object_id, content_epoch) in live_extents {
            self.record_pending_live_extent(ino, block_index, object_id, content_epoch);
        }
    }

    fn classify_unresolved_pending_uploads(&mut self, removed: &HashSet<Ino>) {
        let mut unbound = HashMap::new();
        for op in self.pending_catalog.ops() {
            if self.seen_replay_inodes.contains(&op.ino) {
                continue;
            }
            // A removal candidate may have reconciled since the initial scan.
            // Only a completed removal can retire its pending bytes.
            let stale = if self.lost_unpublished_upload_inodes.contains(&op.ino) {
                removed.contains(&op.ino)
            } else {
                *unbound
                    .entry(op.ino)
                    .or_insert_with(|| self.vfs.confirmed_unbound(op.ino))
            };
            if !stale {
                self.quarantined_object_ids.insert(op.object_id);
                continue;
            }
            let key = pending_upload_key(op);
            if !self.valid_pending_uploads.contains(&key) {
                self.stale_pending_uploads.insert(key, op.clone());
            }
        }
    }

    fn cancel_stale_pending_uploads(&self) {
        if self.stale_pending_uploads.is_empty() {
            return;
        }

        for op in self.stale_pending_uploads.values() {
            self.vfs.cached_store.cancel_upload(op);
            self.vfs
                .state
                .upload
                .pending_evictions
                .lock()
                .remove(&op.object_id);
            self.vfs
                .debug_pending_inode_state(op.ino, "startup_stale_pending_upload_canceled");
        }
    }

    fn remove_lost_unpublished_upload_inodes(&self) -> HashSet<Ino> {
        let mut removed = HashSet::new();
        for ino in &self.lost_unpublished_upload_inodes {
            let meta = self.vfs.sync_meta();
            let attr = match meta.get_attr(*ino) {
                Ok(attr) => attr,
                Err(MetaError::InodeNotFound(missing)) if missing == *ino => {
                    // An earlier cleanup may already have retired this inode.
                    if self.vfs.confirmed_unbound(*ino) {
                        removed.insert(*ino);
                    }
                    continue;
                }
                Err(error) => {
                    warn!(
                        ino,
                        error = %error,
                        "startup recovery failed to load lost unpublished upload inode"
                    );
                    continue;
                }
            };
            if !self.should_remove_unpublished_regular_inode(&attr) {
                continue;
            }
            if attr.nlink == 1 {
                // Only the single abandoned writer placeholder may be detached.
                let Ok(bindings) = meta.entry_bindings_for_inode(*ino) else {
                    continue;
                };
                let [(parent, name)] = bindings.as_slice() else {
                    continue;
                };
                if *parent != attr.parent
                    || !matches!(
                        meta.remove_entry_if_matches(*parent, name, *ino),
                        Ok(Some(_))
                    )
                {
                    continue;
                }
            }
            // Recheck all bindings in the transaction that retires the inode.
            match meta.finalize_orphan_inode(*ino, InodeAttr::now_nanos() / 1_000_000_000) {
                Ok(OrphanInodeFinalization::Removed { .. }) => {
                    removed.insert(*ino);
                }
                Ok(OrphanInodeFinalization::Live | OrphanInodeFinalization::Deferred) => {}
                Err(error) => {
                    warn!(ino, error = %error, "startup recovery could not finalize unpublished orphan");
                }
            }
        }
        removed
    }

    fn mark_live_zero_size_unpublished_inodes_ready(&self) {
        if self.live_zero_size_unpublished_inodes.is_empty() {
            return;
        }

        let meta = self.vfs.sync_meta();
        for ino in &self.live_zero_size_unpublished_inodes {
            let attr = match meta.get_attr(*ino) {
                Ok(attr) => attr,
                Err(MetaError::InodeNotFound(_)) => continue,
                Err(error) => {
                    warn!(
                        ino,
                        error = %error,
                        "startup recovery failed to load live zero-size unpublished inode"
                    );
                    continue;
                }
            };
            if !Self::is_live_zero_size_unpublished_draft(&attr)
                && !attr.is_unpublished_empty_draft()
            {
                continue;
            }
            match meta.publish_regular_file_overlay_to_base_if_matches(*ino, attr.content_epoch) {
                Ok(true) => info!(
                    ino,
                    "startup recovery published live zero-size unpublished inode"
                ),
                Ok(false) => warn!(
                    ino,
                    "startup recovery could not publish live zero-size unpublished inode"
                ),
                Err(error) => warn!(
                    ino,
                    error = %error,
                    "startup recovery failed to publish live zero-size unpublished inode"
                ),
            }
        }
    }

    fn live_extents_batch(&self) -> Vec<(Ino, u32, u64, u64)> {
        let mut extents: Vec<_> = self
            .live_extents
            .iter()
            .map(|(&(ino, block_index), extent)| {
                (ino, block_index, extent.object_id, extent.content_epoch)
            })
            .collect();
        extents.sort_by_key(|(ino, block_index, _, _)| (*ino, *block_index));
        extents
    }

    fn queued_epoch_count(&self) -> usize {
        self.pending_epoch_finalizations.len()
    }

    fn record_live_extent_entry(
        &mut self,
        ino: Ino,
        block_index: u32,
        object_id: u64,
        content_epoch: u64,
        allow_equal_epoch: bool,
    ) {
        let next = ExtentRecordId {
            object_id,
            content_epoch,
        };
        match self.live_extents.entry((ino, block_index)) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(next);
            }
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                let current_epoch = entry.get().content_epoch;
                if next.content_epoch > current_epoch
                    || (allow_equal_epoch && next.content_epoch == current_epoch)
                {
                    entry.insert(next);
                }
            }
        }
    }

    fn record_live_extent(
        &mut self,
        ino: Ino,
        block_index: u32,
        object_id: u64,
        content_epoch: u64,
    ) {
        self.record_live_extent_entry(ino, block_index, object_id, content_epoch, true);
    }

    fn record_pending_live_extent(
        &mut self,
        ino: Ino,
        block_index: u32,
        object_id: u64,
        content_epoch: u64,
    ) {
        self.record_live_extent_entry(ino, block_index, object_id, content_epoch, false);
    }

    fn cleanup_orphan_dirty_payloads(&mut self, reachable_object_ids: Option<&HashSet<u64>>) {
        if self.dirty_set.is_empty() {
            return;
        }
        if !self.quarantined_inodes.is_empty() {
            self.warn_orphan_dirty_payloads();
            return;
        }
        if !self.retain_non_metadata_reachable_dirty_payloads(reachable_object_ids) {
            return;
        }
        self.remove_orphan_dirty_payloads();
    }

    fn retain_non_metadata_reachable_dirty_payloads(
        &mut self,
        reachable_object_ids: Option<&HashSet<u64>>,
    ) -> bool {
        if let Some(reachable_object_ids) = reachable_object_ids {
            self.dirty_set
                .retain(|object_id| !reachable_object_ids.contains(object_id));
            true
        } else {
            self.dirty_set.clear();
            false
        }
    }

    fn remove_orphan_dirty_payloads(&mut self) {
        if self.dirty_set.is_empty() {
            return;
        }
        let orphan_object_ids: Vec<_> = self.dirty_set.iter().copied().collect();
        for object_id in &orphan_object_ids {
            warn!(
                object_id,
                "removing orphan dirty payload object without metadata reference"
            );
        }
        let removed = self.remove_startup_local_payloads(&orphan_object_ids);
        let removed_count = removed.len() as u64;
        self.removed_orphan_dirty_object_ids.extend(removed);
        self.orphan_dirty_payloads_removed = self
            .orphan_dirty_payloads_removed
            .saturating_add(removed_count);
        self.vfs
            .state
            .upload
            .upload_canceled_stale
            .fetch_add(removed_count, Ordering::Relaxed);
        info!(
            orphan_dirty_payloads = removed_count,
            "startup cleanup removed orphan dirty local backend entries"
        );
        self.dirty_set
            .retain(|object_id| !self.removed_orphan_dirty_object_ids.contains(object_id));
    }

    /// Returns only the objects fully removed, for callers to count and forget.
    fn remove_startup_local_payloads(&self, object_ids: &[u64]) -> Vec<u64> {
        let mut unstaged = Vec::with_capacity(object_ids.len());
        for &object_id in object_ids {
            match self.vfs.cached_store.remove_staged_upload(object_id) {
                Ok(()) => unstaged.push(object_id),
                Err(error) => warn!(
                    object_id,
                    error = %error,
                    "startup replay upload-stage cleanup failed"
                ),
            }
        }
        // A per-object removal costs one durable index commit, which kept mounts
        // from becoming ready for minutes after heavy overwrites.
        let mut removed = Vec::with_capacity(unstaged.len());
        // Chunking here bounds the per-object retry after a failed batch.
        for batch in unstaged.chunks(studiofs_cache::PAYLOAD_REMOVAL_CHUNK_OBJECTS) {
            if let Err(error) = self.vfs.local_payload_backend.remove_batch(batch) {
                // A failed batch does not name the objects it reached.
                warn!(
                    object_count = batch.len(),
                    error = %error,
                    "startup replay batched local payload cleanup failed; retrying each object"
                );
                for &object_id in batch {
                    match self.vfs.local_payload_backend.remove(object_id) {
                        Ok(()) => removed.push(object_id),
                        Err(error) => warn!(
                            object_id,
                            error = %error,
                            "startup replay local payload cleanup failed"
                        ),
                    }
                }
            } else {
                removed.extend_from_slice(batch);
            }
        }
        self.vfs.cached_store.remove_hot_upload_batch(&removed);
        let mut pending_evictions = self.vfs.state.upload.pending_evictions.lock();
        for object_id in &removed {
            pending_evictions.remove(object_id);
        }
        drop(pending_evictions);
        removed
    }

    fn cleanup_unreferenced_local_payloads(
        &mut self,
        local_object_ids: Vec<u64>,
        protected_object_ids: &HashSet<u64>,
        reachable_object_ids: Option<&HashSet<u64>>,
    ) {
        if local_object_ids.is_empty() {
            return;
        }

        let Some(reachable_object_ids) = reachable_object_ids else {
            return;
        };

        let stale_object_ids: Vec<_> = local_object_ids
            .into_iter()
            .filter(|object_id| {
                !reachable_object_ids.contains(object_id)
                    && !protected_object_ids.contains(object_id)
                    && !self.quarantined_object_ids.contains(object_id)
                    && !self.removed_orphan_dirty_object_ids.contains(object_id)
            })
            .collect();
        if stale_object_ids.is_empty() {
            return;
        }

        let removed_count = self.remove_startup_local_payloads(&stale_object_ids).len() as u64;

        self.unreferenced_local_payloads_removed = self
            .unreferenced_local_payloads_removed
            .saturating_add(removed_count);
        self.vfs
            .state
            .upload
            .upload_canceled_stale
            .fetch_add(removed_count, Ordering::Relaxed);
        info!(
            unreferenced_payloads = removed_count,
            "startup cleanup removed local payload objects without metadata references"
        );
    }

    fn metadata_reachable_object_ids(&self) -> Option<HashSet<u64>> {
        match self.vfs.sync_meta().get_cache_referenced_object_ids() {
            Ok(ids) => Some(ids),
            Err(error) => {
                warn!(
                    error = %error,
                    "failed to enumerate metadata reachability during startup recovery; preserving local payload objects"
                );
                None
            }
        }
    }

    fn warn_orphan_dirty_payloads(&self) {
        warn!(
            quarantined_inodes = self.quarantined_inodes.len(),
            orphan_dirty_payloads = self.dirty_set.len(),
            "startup recovery preserved dirty local backend entries because invalid graphs were quarantined"
        );
    }

    fn finish(mut self) {
        self.merge_pending_live_extents();
        let replayed_blocks = self.restored_live_extents as u64;
        let mut replayed_object_ids: Vec<_> = self
            .replay_ops
            .iter()
            .map(|(_, _, _, object_id, _, _)| *object_id)
            .collect();
        replayed_object_ids.sort_unstable();
        replayed_object_ids.dedup();
        let replayed_bytes = replayed_object_ids.iter().fold(0_u64, |total, object_id| {
            total.saturating_add(
                self.recovered_dirty_object_bytes
                    .get(object_id)
                    .copied()
                    .unwrap_or(0),
            )
        });
        let replayed_epochs: BTreeSet<_> = self
            .replay_ops
            .iter()
            .map(|(ino, _, _, _, content_epoch, _)| (*ino, *content_epoch))
            .collect();
        self.vfs
            .state
            .metrics
            .zeroio_replay_failures
            .fetch_add(self.replay_failures, Ordering::Relaxed);

        if !self.replay_ops.is_empty() {
            info!(
                replayed_dirty_payloads = self.replay_ops.len(),
                restored_live_extents = self.restored_live_extents,
                "startup replay restored runtime pending uploads from local backend"
            );
        }

        let live_extents = self.live_extents_batch();
        if !live_extents.is_empty() {
            self.vfs.record_live_extents(&live_extents);
        }
        if !self.replay_ops.is_empty() {
            if let Err(error) = self
                .vfs
                .cached_store
                .link_upload_stage_batch(&replayed_object_ids)
            {
                warn!(
                    replayed_dirty_payloads = self.replay_ops.len(),
                    replayed_object_count = replayed_object_ids.len(),
                    error = %error,
                    "startup replay failed to restore upload links for runtime pending uploads"
                );
            }
            self.vfs.cached_store.submit_uploads_batch(&self.replay_ops);
            for (ino, _) in replayed_epochs.iter().copied() {
                self.vfs.state.file_session.note_background_transition(
                    ino,
                    FileSessionOperation::Upload,
                    "queued",
                );
            }
        }

        let removed = self.remove_lost_unpublished_upload_inodes();
        self.classify_unresolved_pending_uploads(&removed);
        self.discard_quarantined_dirty_objects();
        self.mark_live_zero_size_unpublished_inodes_ready();
        for (ino, content_epoch) in &self.pending_epoch_finalizations {
            self.vfs.queue_epoch_finalization(*ino, *content_epoch);
        }
        if self.queued_epoch_count() > 0 {
            debug!(
                queued_epochs = self.queued_epoch_count(),
                "seeded epoch finalizer queue from metadata"
            );
        }
        self.cancel_stale_pending_uploads();
        {
            let mut replay_counts = self.vfs.state.upload.startup_replay_counts.lock();
            for (ino, content_epoch) in replayed_epochs.iter().copied() {
                *replay_counts.entry((ino, content_epoch)).or_insert(0) += 1;
            }
        }

        for (ino, content_epoch) in replayed_epochs
            .iter()
            .copied()
            .take(ZEROIO_REPLAY_EVENT_SAMPLE_LIMIT)
        {
            self.vfs.record_runtime_event(
                "zeroio",
                "epoch_replayed_after_restart",
                "zeroio epoch replayed after restart",
                serde_json::json!({
                    "ino": ino,
                    "content_epoch": content_epoch,
                    "path": self.vfs.best_effort_path_for_inode(ino),
                }),
            );
        }
        let local_object_ids = self.vfs.local_payload_backend.object_ids();
        let reachable_object_ids = if self.dirty_set.is_empty() && local_object_ids.is_empty() {
            None
        } else {
            self.metadata_reachable_object_ids()
        };
        self.cleanup_orphan_dirty_payloads(reachable_object_ids.as_ref());
        let protected_object_ids: HashSet<_> = replayed_object_ids
            .iter()
            .copied()
            .chain(self.dirty_set.iter().copied())
            .chain(live_extents.iter().map(|(_, _, object_id, _)| *object_id))
            .collect();
        self.cleanup_unreferenced_local_payloads(
            local_object_ids,
            &protected_object_ids,
            reachable_object_ids.as_ref(),
        );

        self.vfs.record_runtime_event(
            "zeroio",
            "startup_replay_summary",
            "zeroio startup replay summary",
            serde_json::json!({
                "replayed_epochs": replayed_epochs.len() as u64,
                "replayed_blocks": replayed_blocks,
                "replayed_bytes": replayed_bytes,
                "queued_uploads": self.replay_ops.len() as u64,
                "queued_publish_ready_epochs": self.queued_epoch_count() as u64,
                "quarantined_inodes": self.quarantined_inodes.len() as u64,
                "orphan_dirty_payloads_removed": self.orphan_dirty_payloads_removed,
                "unreferenced_local_payloads_removed": self.unreferenced_local_payloads_removed,
                "discarded_memory_only_bytes": 0_u64,
                "replay_failures": self.replay_failures,
            }),
        );

        if !self.quarantined_inodes.is_empty() {
            self.vfs
                .cancel_pending_uploads_for_inodes(&self.quarantined_inodes);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vfs::tests::{FileGraphMetaFixture, make_unstarted_test_vfs};
    use studiofs_meta::MetaGc;
    use studiofs_meta::engine::MetaInodes;
    use studiofs_meta::schema::{InodeLifecycleState, PayloadRef};

    fn zero_size_unpublished_attr(nlink: u32) -> InodeAttr {
        let mut attr = InodeAttr::new_file(42, 1, 0, 0, 0o644);
        attr.upload_state = MetaUploadState::Uploading;
        attr.nlink = nlink;
        attr
    }

    #[test]
    fn live_zero_size_unpublished_draft_should_match_linked_inode() {
        let attr = zero_size_unpublished_attr(1);

        assert!(
            StartupReplayCoordinator::is_live_zero_size_unpublished_draft(&attr),
            "startup replay should restore linked zero-size unpublished drafts to ready"
        );
    }

    #[test]
    fn live_zero_size_unpublished_draft_should_match_hard_linked_inode() {
        let attr = zero_size_unpublished_attr(2);

        assert!(
            StartupReplayCoordinator::is_live_zero_size_unpublished_draft(&attr),
            "startup replay should restore hard-linked zero-size unpublished drafts to ready"
        );
    }

    #[test]
    fn live_zero_size_unpublished_draft_should_not_match_unlinked_inode() {
        let attr = zero_size_unpublished_attr(0);

        assert!(
            !StartupReplayCoordinator::is_live_zero_size_unpublished_draft(&attr),
            "startup replay should reserve deletion cleanup for unlinked zero-size unpublished inodes"
        );
    }

    #[test]
    fn live_zero_size_unpublished_draft_should_not_match_advanced_epoch() {
        let mut attr = zero_size_unpublished_attr(1);
        attr.content_epoch = attr.content_epoch.saturating_add(1);

        assert!(
            !StartupReplayCoordinator::is_live_zero_size_unpublished_draft(&attr),
            "startup replay should leave advanced zero-size epochs on the finalizer path"
        );
    }

    #[test]
    fn lost_unpublished_regular_upload_should_not_match_linked_zero_size_inode() {
        let attr = zero_size_unpublished_attr(1);

        assert!(
            !StartupReplayCoordinator::is_lost_unpublished_regular_upload(&attr),
            "startup replay must preserve linked zero-size unpublished inodes"
        );
    }

    #[test]
    fn lost_unpublished_regular_upload_should_not_match_hard_linked_zero_size_inode() {
        let attr = zero_size_unpublished_attr(2);

        assert!(
            !StartupReplayCoordinator::is_lost_unpublished_regular_upload(&attr),
            "startup replay must preserve hard-linked zero-size unpublished inodes"
        );
    }

    #[test]
    fn lost_unpublished_regular_upload_should_match_unlinked_zero_size_inode() {
        let attr = zero_size_unpublished_attr(0);

        assert!(
            StartupReplayCoordinator::is_lost_unpublished_regular_upload(&attr),
            "startup replay should still clean up unlinked zero-size unpublished inodes"
        );
    }

    #[test]
    fn unclean_replay_cancels_upload_only_for_retired_writer_intent() {
        use studiofs_meta::MetaNamespace;

        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "startup-pending-writers");
        let stage = |name: &[u8], object_id| {
            let mut attr = vfs.create(1, name, 0, 0, 0o644).unwrap();
            attr.content_epoch = 1;
            attr.upload_state = MetaUploadState::Uploading;
            meta.set_attr(&attr).unwrap();
            vfs.local_payload_backend()
                .put(object_id, b"data", false)
                .unwrap();
            vfs.cached_store().submit_upload(attr.ino, 0, object_id, 1);
            meta.get_attr(attr.ino).unwrap()
        };
        let abandoned = stage(b"abandoned", 9811);
        let mut recovered = stage(b"recovered", 9812);
        let removed = stage(b"removed", 9813);
        let bound = stage(b"bound", 9814);
        let pending = vfs.cached_store().snapshot_pending_uploads();
        assert_eq!(pending.len(), 4);
        let mut replay = StartupReplayCoordinator::new(&vfs, &pending, true, Some(HashSet::new()));
        for attr in [&abandoned, &recovered, &removed, &bound] {
            replay.process_attr(attr);
            assert!(replay.lost_unpublished_upload_inodes.contains(&attr.ino));
        }
        // A later local attribute can invalidate the initial cleanup decision.
        recovered.size = 4;
        meta.set_attr(&recovered).unwrap();
        meta.remove_entry(1, b"removed").unwrap();
        meta.remove_attr(removed.ino).unwrap();
        meta.remove_attr(bound.ino).unwrap();
        replay.finish();

        assert_eq!(meta.lookup(1, b"recovered").unwrap().ino, recovered.ino);
        assert!(vfs.local_payload_backend().contains(9812));
        assert_eq!(
            vfs.pending_uploads_for_inode(recovered.ino),
            vec![(0, 9812, 1)]
        );
        assert!(matches!(
            meta.get_attr(abandoned.ino),
            Err(MetaError::InodeNotFound(_))
        ));
        assert!(matches!(
            meta.lookup(1, b"abandoned"),
            Err(MetaError::EntryNotFound { .. })
        ));
        assert!(vfs.pending_uploads_for_inode(abandoned.ino).is_empty());
        assert!(!vfs.local_payload_backend().contains(9811));
        assert!(!vfs.cached_store().is_pinned(9811));
        assert_eq!(vfs.pending_uploads_for_inode(bound.ino), vec![(0, 9814, 1)]);
        assert!(vfs.local_payload_backend().contains(9814));
        assert!(vfs.pending_uploads_for_inode(removed.ino).is_empty());
        assert!(!vfs.local_payload_backend().contains(9813));
    }

    #[test]
    fn unclean_replay_should_not_remove_hard_linked_draft_without_landing_record() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) =
            make_unstarted_test_vfs(&tmp, "startup-replay-hard-linked-draft-predicate");
        let coordinator = StartupReplayCoordinator::new(&vfs, &[], true, Some(HashSet::new()));
        let attr = zero_size_unpublished_attr(2);

        assert!(
            !coordinator.should_remove_unpublished_regular_inode(&attr),
            "single-parent cleanup cannot safely remove a hard-linked inode"
        );
    }

    #[test]
    fn unclean_replay_should_not_finalize_landing_backed_draft() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) =
            make_unstarted_test_vfs(&tmp, "startup-replay-landing-backed-draft");
        let attr = zero_size_unpublished_attr(1);
        let mut coordinator =
            StartupReplayCoordinator::new(&vfs, &[], true, Some(HashSet::from([attr.ino])));

        coordinator.process_attr(&attr);

        assert!(
            !coordinator
                .live_zero_size_unpublished_inodes
                .contains(&attr.ino),
            "landing recovery must materialize data before the draft becomes publishable"
        );
    }

    #[test]
    fn startup_replay_should_publish_live_zero_size_draft() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "startup-replay-live-zero-size-draft");
        let created = vfs
            .create(1, b"recovered-empty.bin", 0, 0, 0o644)
            .expect("create empty draft");
        let mut attr = meta.get_attr(created.ino).expect("load empty draft");
        attr.upload_state = MetaUploadState::Uploading;
        // set_attr normalizes equal epochs and sizes to Ready. Supply the
        // interrupted state directly to the replay classifier.
        assert!(StartupReplayCoordinator::is_live_zero_size_unpublished_draft(&attr));

        let mut coordinator = StartupReplayCoordinator::new(&vfs, &[], true, Some(HashSet::new()));
        coordinator.process_attr(&attr);
        assert!(
            coordinator
                .live_zero_size_unpublished_inodes
                .contains(&created.ino),
            "startup replay must classify the interrupted empty draft for publication"
        );
        coordinator.finish();

        let recovered = meta
            .get_attr(created.ino)
            .expect("load recovered empty file");
        assert!(
            !recovered.is_unpublished_empty_draft(),
            "startup replay must make the recovered empty-file namespace publishable: {recovered:?}"
        );
    }

    #[test]
    fn finish_keeps_uploaded_live_extent_until_epoch_finalization() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "startup-replay-live-extent-cleanup");
        let created = vfs
            .create(1, b"pending-finalization.bin", 0, 0, 0o644)
            .expect("create test file");
        let object_id = 991_339;
        let payload = b"uploaded payload awaiting epoch finalization";

        vfs.local_payload_backend()
            .put(object_id, payload, true)
            .expect("persist uploaded local payload");
        vfs.local_payload_backend()
            .mark_uploaded(object_id)
            .expect("mark uploaded local payload");
        vfs.local_payload_backend()
            .sync_data()
            .expect("sync uploaded local payload");

        let mut attr = meta.get_attr(created.ino).expect("load test attr");
        attr.size = payload.len() as u64;
        attr.committed_size = 0;
        attr.content_epoch = 1;
        attr.committed_content_epoch = 0;
        attr.upload_state = MetaUploadState::Uploading;
        meta.set_attr(&attr).expect("persist nonfinalized attr");
        meta.stage_payload_slice(
            created.ino,
            0,
            &PayloadRef::new_partial(object_id, payload.len() as u32),
        )
        .expect("persist uploaded payload slice");

        let mut coordinator = StartupReplayCoordinator::new(&vfs, &[], false, None);
        coordinator.process_attr(&attr);
        assert_eq!(
            coordinator
                .live_extents
                .get(&(created.ino, 0))
                .map(|extent| extent.object_id),
            Some(object_id),
            "startup replay should retain the nonfinalized extent before cleanup"
        );

        meta.remove_attr(created.ino)
            .expect("model transient metadata reachability gap");
        assert!(
            !meta
                .get_referenced_object_ids()
                .expect("read transient reachability")
                .contains(&object_id),
            "test setup should leave the recovered live extent temporarily unreachable from metadata"
        );

        coordinator.finish();

        assert!(
            vfs.local_payload_backend().contains(object_id),
            "startup cleanup must keep an uploaded extent already retained for epoch finalization"
        );
        assert_eq!(
            vfs.state
                .upload
                .upload_canceled_stale
                .load(Ordering::Relaxed),
            0,
            "startup cleanup must not classify a recovered live extent as stale"
        );
    }

    #[test]
    fn startup_replay_promotes_uploaded_overlay_before_epoch_finalization() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, meta) =
            make_unstarted_test_vfs(&tmp, "startup-replay-uploaded-overlay-promotion");
        let created = vfs
            .create(1, b"uploaded-overlay.bin", 0, 0, 0o644)
            .expect("create test file");
        let object_id = 991_340;
        let payload = b"uploaded payload with an unrecorded metadata completion";

        vfs.local_payload_backend()
            .put(object_id, payload, true)
            .expect("persist uploaded local payload");
        vfs.local_payload_backend()
            .mark_uploaded(object_id)
            .expect("mark uploaded local payload");
        vfs.local_payload_backend()
            .sync_data()
            .expect("sync uploaded local payload");

        let mut attr = meta.get_attr(created.ino).expect("load test attr");
        attr.size = payload.len() as u64;
        attr.committed_size = 0;
        attr.content_epoch = 1;
        attr.committed_content_epoch = 0;
        attr.upload_state = MetaUploadState::Uploading;
        meta.set_attr(&attr).expect("persist nonfinalized attr");
        meta.stage_payload_slice(
            created.ino,
            0,
            &PayloadRef::new_partial(object_id, payload.len() as u32),
        )
        .expect("persist local-only payload slice");

        let mut coordinator = StartupReplayCoordinator::new(&vfs, &[], false, None);
        coordinator.process_attr(&attr);

        let lifecycle = meta
            .get_inode_lifecycle(created.ino)
            .expect("load recovered inode lifecycle")
            .expect("recovered inode lifecycle");
        assert_eq!(
            lifecycle.state,
            InodeLifecycleState::PublishReady,
            "an uploaded local object must make its metadata overlay publishable"
        );
    }
}
