use super::super::{FileSessionOperation, Ino, InodeAttr, StudioVfs, VfsError, VfsResult};
use crate::VfsMeta;
use crate::runtime::{
    MetaExecutor, TimeoutOrCancel, run_meta_maintenance, run_with_timeout_or_cancel,
};
use crate::utils::now_unix_millis;
use bytes::Bytes;
use futures::future::join_all;
use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use studiofs_cache::upload_queue::{ObjectFileMapping, PendingUpload};
use studiofs_data::object::{
    CLOUD_FRAGMENT_COUNT, CLOUD_FRAGMENT_SIZE, format_object_fragment_keys,
};
use studiofs_meta::schema::{
    ChunkId, DEFAULT_CHUNK_SIZE, FileType, PayloadRef, PayloadRefState, ResolvedSliceSource,
    ResolvedSliceSpan, SliceId, SliceOrder, SliceRange, SliceRecord, block_index_from_offset,
    chunk_id_from_offset, chunk_start_offset,
};
use studiofs_meta::snapshot_ports::UploadedFragmentLedgerEntry;
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore, oneshot};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

const UPLOAD_WORKER_YIELD_EVERY_OPS: u32 = super::super::UPLOAD_WORKER_YIELD_EVERY_OPS;
const FOREGROUND_UPLOAD_REREAD_LIMIT_BYTES_PER_SEC: u64 = 1024 * 1024 * 1024;
const FOREGROUND_UPLOAD_REREAD_YIELD: Duration = Duration::from_millis(50);

#[derive(Debug, Default)]
struct ReadyUploads {
    per_inode: BTreeMap<Ino, VecDeque<PendingUpload>>,
    ready_inodes: VecDeque<Ino>,
    ready_set: HashSet<Ino>,
}

type DelayedUploads = BTreeMap<u64, VecDeque<PendingUpload>>;

#[cfg(test)]
#[derive(Default)]
struct DeletionSweepWork {
    tombstones_copied: usize,
    delayed_ops_inspected: usize,
}

impl ReadyUploads {
    fn push_back(&mut self, op: PendingUpload) {
        let ino = op.ino;
        self.per_inode.entry(ino).or_default().push_back(op);
        if self.ready_set.insert(ino) {
            self.ready_inodes.push_back(ino);
        }
    }

    fn pop_front(&mut self) -> Option<PendingUpload> {
        while let Some(ino) = self.ready_inodes.pop_front() {
            self.ready_set.remove(&ino);
            let mut remove_inode = false;
            let item = {
                let queue = self.per_inode.get_mut(&ino)?;
                let item = queue.pop_front();
                if queue.is_empty() {
                    remove_inode = true;
                } else {
                    self.ready_inodes.push_back(ino);
                    self.ready_set.insert(ino);
                }
                item
            };

            if remove_inode {
                self.per_inode.remove(&ino);
            }

            if item.is_some() {
                return item;
            }
        }
        None
    }

    fn is_empty(&self) -> bool {
        self.per_inode.is_empty()
    }

    fn remove_inodes(&mut self, inos: &HashSet<Ino>) -> Vec<PendingUpload> {
        if inos.is_empty() {
            return Vec::new();
        }

        let mut removed = Vec::new();
        self.per_inode.retain(|ino, queue| {
            if inos.contains(ino) {
                removed.extend(queue.drain(..));
                self.ready_set.remove(ino);
                false
            } else {
                true
            }
        });
        if !removed.is_empty() {
            self.ready_inodes.retain(|ino| !inos.contains(ino));
        }
        removed
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UploadOutcome {
    Completed,
    CancelledDeleted,
    CancelledStale,
    Requeued,
    QuarantinedInvalidRegularFileGraph,
    Shutdown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SingleUploadOutcome {
    Completed,
    CancelledDeleted,
    CancelledStale,
    Requeued,
    Shutdown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StaleUploadDisposition {
    Uncovered,
    Requeued,
}

impl StaleUploadDisposition {
    fn protects_payload(self) -> bool {
        !matches!(self, Self::Uncovered)
    }
}

#[derive(Clone, Copy, Debug)]
struct UploadedObjectReconcile {
    keep_local_object: bool,
    finalize_content_epoch: u64,
}

const POST_PUT_STALE_RECONCILE_ATTEMPTS: usize = 16;
const POST_PUT_STALE_RECONCILE_DELAY_MS: u64 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RemoteVisibility {
    Visible,
    NotVisible,
    Cancelled,
}

#[derive(Debug)]
enum UploadPutOutcome {
    Uploaded(Option<u64>),
    Cancelled,
    Failed(VfsError),
}

fn foreground_upload_reread_slot_cost(
    foreground_active: bool,
    foreground_cost: u32,
    max_slots: u32,
) -> u32 {
    if foreground_active {
        foreground_cost.clamp(1, max_slots.max(1))
    } else {
        1
    }
}

fn foreground_upload_reread_pacing_delay(foreground_active: bool, reread_bytes: usize) -> Duration {
    if !foreground_active || reread_bytes == 0 {
        return Duration::ZERO;
    }
    let limit = FOREGROUND_UPLOAD_REREAD_LIMIT_BYTES_PER_SEC.max(1) as u128;
    let nanos = (reread_bytes as u128)
        .saturating_mul(1_000_000_000u128)
        .div_ceil(limit)
        .min(u64::MAX as u128) as u64;
    Duration::from_nanos(nanos)
}

fn uploaded_object_reattach_slices(
    spans: &[ResolvedSliceSpan],
    object_id: u64,
    mapping: ObjectFileMapping,
    block_size: u32,
) -> Option<Vec<(ChunkId, Vec<SliceRecord>)>> {
    let offset = mapping.file_offset;
    let request_end = offset.checked_add(mapping.len)?;
    let object_file_offset = offset.checked_sub(mapping.object_offset)?;
    let mut chunk_slices: BTreeMap<ChunkId, Vec<SliceRecord>> = BTreeMap::new();

    for span in spans {
        let span_start = chunk_start_offset(span.chunk_id, DEFAULT_CHUNK_SIZE)
            .checked_add(u64::from(span.range.start))?;
        let span_end = chunk_start_offset(span.chunk_id, DEFAULT_CHUNK_SIZE)
            .checked_add(u64::from(span.range.end))?;
        let start = span_start.max(offset);
        let end = span_end.min(request_end);
        if start >= end {
            continue;
        }

        let should_reattach = match span.source {
            ResolvedSliceSource::Hole => span.payload.is_none(),
            ResolvedSliceSource::Overlay | ResolvedSliceSource::Base => span
                .payload
                .as_ref()
                .is_some_and(|payload| payload.object_id == object_id),
            ResolvedSliceSource::OverlayTombstone | ResolvedSliceSource::BaseTombstone => {
                return None;
            }
        };

        if should_reattach {
            append_uploaded_object_reattach_slices(
                &mut chunk_slices,
                object_id,
                object_file_offset,
                start,
                end,
                block_size,
            )?;
        }
    }

    if chunk_slices.is_empty() {
        return None;
    }
    Some(chunk_slices.into_iter().collect())
}

/// Reports whether `object_id` already backs the latest graph for every span
/// a reattach could fill, leaving no hole or tombstone in the uploaded range.
fn uploaded_object_is_current(spans: &[ResolvedSliceSpan], object_id: u64) -> bool {
    let mut referenced = false;
    for span in spans {
        match span.source {
            ResolvedSliceSource::Hole
            | ResolvedSliceSource::OverlayTombstone
            | ResolvedSliceSource::BaseTombstone => return false,
            ResolvedSliceSource::Overlay | ResolvedSliceSource::Base => {
                referenced |= span
                    .payload
                    .as_ref()
                    .is_some_and(|payload| payload.object_id == object_id);
            }
        }
    }
    referenced
}

fn append_uploaded_object_reattach_slices(
    chunk_slices: &mut BTreeMap<ChunkId, Vec<SliceRecord>>,
    object_id: u64,
    object_file_offset: u64,
    start: u64,
    end: u64,
    block_size: u32,
) -> Option<()> {
    let mut cursor = start;
    while cursor < end {
        let chunk_id = chunk_id_from_offset(cursor, DEFAULT_CHUNK_SIZE);
        let chunk_start = chunk_start_offset(chunk_id, DEFAULT_CHUNK_SIZE);
        let chunk_end = chunk_start.checked_add(u64::from(DEFAULT_CHUNK_SIZE))?;
        let part_end = end.min(chunk_end);
        let chunk_offset = u32::try_from(cursor.checked_sub(chunk_start)?).ok()?;
        let part_len = u32::try_from(part_end.checked_sub(cursor)?).ok()?;
        let object_offset = u32::try_from(cursor.checked_sub(object_file_offset)?).ok()?;
        let range = SliceRange::new(chunk_offset, chunk_offset.checked_add(part_len)?)?;
        let mut payload = if part_len == block_size {
            PayloadRef::new_full(object_id, part_len)
        } else {
            PayloadRef::new_partial(object_id, part_len)
        };
        payload.offset = object_offset;

        let mut slice = SliceRecord::new(SliceId(0), SliceOrder(0), range, payload);
        slice.payload_state = PayloadRefState::Uploaded;
        chunk_slices.entry(chunk_id).or_default().push(slice);
        cursor = part_end;
    }
    Some(())
}

trait CachedStorePort: Clone + Send + Sync + 'static {
    fn complete_upload(&self, op: &PendingUpload);
    fn submit_upload(&self, op: &PendingUpload);
    fn requeue_upload(&self, op: PendingUpload) -> bool;
    fn requeue_rebased_upload(&self, current: &PendingUpload, rebased: PendingUpload) -> bool;
    fn cancel_upload(&self, op: &PendingUpload);
}

#[derive(Debug)]
struct UploadPayload {
    bytes: Bytes,
    from_indexed_file: bool,
}

trait UploadLocalPayloadPort: Clone + Send + Sync + 'static {
    fn mark_uploading(&self, object_id: u64) -> VfsResult<Option<u64>>;
    fn mark_upload_failed(&self, object_id: u64) -> VfsResult<()>;
    async fn prepare_local_priority_read(&self, object_id: u64) -> VfsResult<()>;
    async fn read_for_upload(
        &self,
        object_id: u64,
        payload_len: u64,
    ) -> VfsResult<Option<UploadPayload>>;
    async fn remove(&self, object_id: u64) -> VfsResult<()>;
    async fn mark_uploaded(
        &self,
        object_id: u64,
        checksum: Option<(u64, UploadPayload, u64)>,
    ) -> VfsResult<()>;
    async fn remove_upload_hot(&self, object_id: u64) -> VfsResult<()>;
    async fn remove_upload_stage(&self, object_id: u64) -> VfsResult<()>;
    fn open_handle_count(&self, ino: Ino) -> usize;
    fn record_deferred_deleted_local_payload(&self, ino: Ino, object_id: u64);
    fn clear_pending_eviction(&self, object_id: u64) -> bool;
}

trait UploadMetaPort: Clone + Send + Sync + 'static {
    async fn get_attr(&self, ino: Ino) -> VfsResult<Option<InodeAttr>>;
    async fn has_regular_file_overlay_object_if_matches(
        &self,
        ino: Ino,
        expected_epoch: u64,
        object_id: u64,
    ) -> VfsResult<bool>;
    async fn regular_file_overlay_objects_if_match(
        &self,
        ino: Ino,
        expected_epoch: u64,
        object_ids: &[u64],
    ) -> VfsResult<Vec<u64>> {
        let mut referenced = Vec::new();
        for &object_id in object_ids {
            if self
                .has_regular_file_overlay_object_if_matches(ino, expected_epoch, object_id)
                .await?
            {
                referenced.push(object_id);
            }
        }
        Ok(referenced)
    }
    async fn mark_regular_file_overlay_object_uploaded_if_matches(
        &self,
        ino: Ino,
        expected_epoch: u64,
        object_id: u64,
    ) -> VfsResult<bool>;
    async fn mark_regular_file_overlay_objects_uploaded_if_match(
        &self,
        ino: Ino,
        expected_epoch: u64,
        object_ids: &[u64],
    ) -> VfsResult<Vec<u64>> {
        let mut marked = Vec::new();
        for &object_id in object_ids {
            if self
                .mark_regular_file_overlay_object_uploaded_if_matches(
                    ino,
                    expected_epoch,
                    object_id,
                )
                .await?
            {
                marked.push(object_id);
            }
        }
        Ok(marked)
    }
    async fn reattach_uploaded_object_if_uncovered(
        &self,
        ino: Ino,
        content_epoch: u64,
        object_id: u64,
        mapping: ObjectFileMapping,
        block_size: u32,
    ) -> VfsResult<Option<u64>>;
    async fn add_pending_deletion(&self, object_id: u64, timestamp: i64) -> VfsResult<()>;
    /// Reports whether any overlay slice references `object_id`, regardless of
    /// the inode's current content epoch.
    async fn has_regular_file_overlay_object(&self, ino: Ino, object_id: u64) -> VfsResult<bool>;
    /// Guard that keeps local size changes on one inode out of an upload
    /// metadata decision until it is dropped.
    type InodeUploadGate: Send;
    /// Waits for the inode's upload session. A truncate holds its flush session
    /// from tombstoning removed payloads until any rollback restores them.
    async fn enter_inode_upload_gate(&self, ino: Ino) -> Self::InodeUploadGate;
}

trait RemoteUploadPort: Clone + Send + Sync + 'static {
    fn adaptive_penalty_ms(&self) -> u64;
    fn upload_admission_delay(&self, adaptive_penalty: Duration) -> Duration;
    fn fragment_keys(&self, object_id: u64) -> Vec<String>;
    async fn all_fragments_visible(
        &self,
        op: &PendingUpload,
        fragment_keys: &[String],
        cancel_token: &CancellationToken,
    ) -> RemoteVisibility;
    async fn upload_fragments(
        &self,
        op: &PendingUpload,
        block_index: u32,
        raw_payload: Bytes,
        fragment_keys: &[String],
        cancel_token: &CancellationToken,
    ) -> UploadPutOutcome;
}

trait UploadShutdownPort: Clone + Send + Sync + 'static {
    fn uploader_shutdown_requested(&self) -> bool;
    fn shutdown_token(&self) -> CancellationToken;
    fn uploader_cancel_token_for_inode(&self, ino: Ino) -> CancellationToken;
    fn maybe_release_upload_cancel_token(&self, ino: Ino);
    fn deleted_inode_marked(&self, ino: Ino) -> bool;
    fn maybe_clear_deleted_inode_marker(&self, ino: Ino);
    fn record_canceled_deleted(&self);
    fn record_canceled_stale(&self);
    fn record_canceled_stale_after_put(&self, bytes_uploaded: u64);
    fn record_requeue(&self);
}

trait UploadPolicyPort: Clone + Send + Sync + 'static {
    fn is_invalid_regular_file_graph_error(&self, error: &VfsError) -> bool;
    async fn invalid_regular_file_graph_attr_size(&self, ino: Ino) -> u64;
    fn quarantine_invalid_regular_file_graph(&self, ino: Ino, size: u64, error: &VfsError);
    fn mark_upload_sticky_error(&self, ino: Ino, error: &VfsError);
    fn clear_upload_sticky_error(&self, ino: Ino);
    fn debug_pending_inode_state(&self, ino: Ino, event: &'static str);
    fn live_extent_epoch_for_object(&self, ino: Ino, object_id: u64) -> Option<u64>;
    async fn refresh_incarnation_state(&self, ino: Ino);
    async fn finalize_completed_upload_epoch(&self, ino: Ino, content_epoch: u64);
}

#[derive(Clone)]
struct UploadProcessor<C, L, M, R, S, P> {
    coordinator: C,
    local_payloads: L,
    meta: M,
    remote: R,
    shutdown: S,
    policy: P,
    block_size: u32,
    upload_requeue_base: Duration,
    upload_requeue_max: Duration,
}

impl<C, L, M, R, S, P> UploadProcessor<C, L, M, R, S, P>
where
    C: CachedStorePort,
    L: UploadLocalPayloadPort,
    M: UploadMetaPort,
    R: RemoteUploadPort,
    S: UploadShutdownPort,
    P: UploadPolicyPort,
{
    async fn process_upload(&self, op: PendingUpload) -> UploadOutcome {
        struct UploadTokenCleanup<S: UploadShutdownPort> {
            shutdown: S,
            ino: Ino,
        }

        impl<S: UploadShutdownPort> Drop for UploadTokenCleanup<S> {
            fn drop(&mut self) {
                self.shutdown.maybe_release_upload_cancel_token(self.ino);
            }
        }

        let _token_cleanup = UploadTokenCleanup {
            shutdown: self.shutdown.clone(),
            ino: op.ino,
        };
        let block_index = block_index_from_offset(op.offset, self.block_size);
        let upload_cancel_token = self.shutdown.uploader_cancel_token_for_inode(op.ino);

        match self
            .process_single_upload(&op, block_index, &upload_cancel_token)
            .await
        {
            Ok(SingleUploadOutcome::Completed) => UploadOutcome::Completed,
            Ok(SingleUploadOutcome::CancelledDeleted) => UploadOutcome::CancelledDeleted,
            Ok(SingleUploadOutcome::CancelledStale) => UploadOutcome::CancelledStale,
            Ok(SingleUploadOutcome::Requeued) => UploadOutcome::Requeued,
            Ok(SingleUploadOutcome::Shutdown) => {
                if self.shutdown.uploader_shutdown_requested() {
                    return UploadOutcome::Shutdown;
                }
                if self.coordinator.requeue_upload(op) {
                    self.shutdown.record_requeue();
                    UploadOutcome::Requeued
                } else {
                    UploadOutcome::Shutdown
                }
            }
            Err(error) => {
                if self.shutdown.uploader_shutdown_requested() {
                    return UploadOutcome::Shutdown;
                }
                if self.policy.is_invalid_regular_file_graph_error(&error) {
                    let attr_size = self
                        .policy
                        .invalid_regular_file_graph_attr_size(op.ino)
                        .await;
                    warn!(
                        object_id = op.object_id,
                        ino = op.ino,
                        error = %error,
                        "upload failed due to invalid regular-file graph, quarantining inode"
                    );
                    if let Err(state_error) = self.local_payloads.mark_upload_failed(op.object_id) {
                        warn!(
                            object_id = op.object_id,
                            error = %state_error,
                            "failed to persist upload failure state while quarantining inode"
                        );
                        self.policy.mark_upload_sticky_error(op.ino, &state_error);
                        return self.requeue_after_terminal_cleanup_failure(op);
                    }
                    self.policy
                        .quarantine_invalid_regular_file_graph(op.ino, attr_size, &error);
                    return UploadOutcome::QuarantinedInvalidRegularFileGraph;
                }
                if self.shutdown.deleted_inode_marked(op.ino) {
                    info!(
                        object_id = op.object_id,
                        ino = op.ino,
                        "upload failed for deleted inode, cancelling: {error}"
                    );
                    if let Err(cancel_error) = self.cancel_upload_for_deleted_inode(&op).await {
                        warn!(
                            object_id = op.object_id,
                            ino = op.ino,
                            error = %cancel_error,
                            "upload cancel cleanup failed for deleted inode; preserving pending upload for retry"
                        );
                        return self.requeue_after_terminal_cleanup_failure(op);
                    }
                    self.shutdown.record_canceled_deleted();
                    self.shutdown.maybe_clear_deleted_inode_marker(op.ino);
                    return UploadOutcome::CancelledDeleted;
                }

                // A superseding write can cancel this worker while local payload
                // I/O is in flight. If that I/O then fails, the error belongs to
                // the obsolete operation and must not poison the inode's writes.
                if upload_cancel_token.is_cancelled() {
                    if self.coordinator.requeue_upload(op.clone()) {
                        self.shutdown.record_requeue();
                        return UploadOutcome::Requeued;
                    }
                    self.shutdown.record_canceled_stale();
                    return UploadOutcome::CancelledStale;
                }

                if let Err(state_error) = self.local_payloads.mark_upload_failed(op.object_id) {
                    warn!(
                        object_id = op.object_id,
                        error = %state_error,
                        "failed to persist upload failure state before requeue"
                    );
                }
                self.policy.mark_upload_sticky_error(op.ino, &error);

                let mut retry_op = op;
                retry_op.retry_count = retry_op.retry_count.saturating_add(1);
                let delay = self.upload_requeue_delay(&retry_op);
                retry_op.not_before_unix_ms = now_unix_millis()
                    .saturating_add(delay.as_millis().clamp(0, u64::MAX as u128) as u64);
                self.shutdown.record_requeue();
                debug!(
                    object_id = retry_op.object_id,
                    ino = retry_op.ino,
                    retry_count = retry_op.retry_count,
                    delay_ms = delay.as_millis() as u64,
                    not_before_unix_ms = retry_op.not_before_unix_ms,
                    "upload processing error, scheduled for delayed requeue: {error}"
                );
                self.policy
                    .debug_pending_inode_state(retry_op.ino, "upload_requeued");

                if !self.shutdown.uploader_shutdown_requested()
                    && !self.coordinator.requeue_upload(retry_op)
                {
                    error!("failed to requeue upload op after error");
                }

                if !self.shutdown.uploader_shutdown_requested() {
                    UploadOutcome::Requeued
                } else {
                    UploadOutcome::Shutdown
                }
            }
        }
    }

    async fn process_single_upload(
        &self,
        op: &PendingUpload,
        block_index: u32,
        upload_cancel_token: &CancellationToken,
    ) -> VfsResult<SingleUploadOutcome> {
        if self.shutdown.uploader_shutdown_requested() {
            return Ok(SingleUploadOutcome::Shutdown);
        }

        if self.shutdown.uploader_shutdown_requested() {
            return Ok(SingleUploadOutcome::Shutdown);
        }

        if self.cancel_upload_if_inode_deleted(op).await? {
            debug!(
                object_id = op.object_id,
                ino = op.ino,
                "process_upload canceled: inode deleted (short-circuit)"
            );
            return Ok(SingleUploadOutcome::CancelledDeleted);
        }

        let adaptive_penalty = Duration::from_millis(self.remote.adaptive_penalty_ms());
        let admission_delay = self.remote.upload_admission_delay(adaptive_penalty);
        if !admission_delay.is_zero() {
            let shutdown_token = self.shutdown.shutdown_token();
            tokio::select! {
                _ = shutdown_token.cancelled() => return Ok(SingleUploadOutcome::Shutdown),
                _ = upload_cancel_token.cancelled() => {
                    return if self.cancel_upload_if_inode_deleted(op).await? {
                        Ok(SingleUploadOutcome::CancelledDeleted)
                    } else {
                        Ok(SingleUploadOutcome::Shutdown)
                    };
                }
                _ = tokio::time::sleep(admission_delay) => {}
            }
        }

        let attr = self.meta.get_attr(op.ino).await?;
        let Some(attr) = attr else {
            self.cancel_upload_for_deleted_inode(op).await?;
            self.shutdown.record_canceled_deleted();
            self.shutdown.maybe_clear_deleted_inode_marker(op.ino);
            return Ok(SingleUploadOutcome::CancelledDeleted);
        };

        if attr.content_epoch != op.content_epoch {
            if self
                .protect_stale_upload_if_covered(op, Some(attr))
                .await?
                .protects_payload()
            {
                return Ok(SingleUploadOutcome::Requeued);
            }
            self.cancel_stale_upload(op).await?;
            return Ok(SingleUploadOutcome::CancelledStale);
        }

        let overlay_object_current = self
            .meta
            .has_regular_file_overlay_object_if_matches(op.ino, op.content_epoch, op.object_id)
            .await?;

        if !overlay_object_current {
            if self
                .protect_stale_upload_if_covered(op, Some(attr))
                .await?
                .protects_payload()
            {
                return Ok(SingleUploadOutcome::Requeued);
            }
            self.cancel_stale_upload(op).await?;
            return Ok(SingleUploadOutcome::CancelledStale);
        }

        self.local_payloads
            .prepare_local_priority_read(op.object_id)
            .await?;

        let t0 = Instant::now();
        let dirty_order = self.local_payloads.mark_uploading(op.object_id)?;
        let fragment_keys = self.remote.fragment_keys(op.object_id);
        let mut remote_object_visible = false;
        if op.retry_count > 0 {
            match self
                .remote
                .all_fragments_visible(op, &fragment_keys, upload_cancel_token)
                .await
            {
                RemoteVisibility::Visible => {
                    remote_object_visible = true;
                }
                RemoteVisibility::NotVisible => {}
                RemoteVisibility::Cancelled => {
                    return if self.cancel_upload_if_inode_deleted(op).await? {
                        Ok(SingleUploadOutcome::CancelledDeleted)
                    } else {
                        Ok(SingleUploadOutcome::Shutdown)
                    };
                }
            }
        }

        let raw_payload = if remote_object_visible {
            None
        } else {
            self.local_payloads
                .read_for_upload(op.object_id, op.payload_len)
                .await?
        };

        let raw_payload = match raw_payload {
            Some(payload) => Some(payload),
            None if remote_object_visible => None,
            None => {
                if op.retry_count > 0 {
                    match self
                        .remote
                        .all_fragments_visible(op, &fragment_keys, upload_cancel_token)
                        .await
                    {
                        RemoteVisibility::Visible => None,
                        RemoteVisibility::NotVisible => {
                            if self.shutdown.deleted_inode_marked(op.ino) {
                                self.cancel_upload_for_deleted_inode(op).await?;
                                return Ok(SingleUploadOutcome::CancelledDeleted);
                            }
                            return Err(VfsError::Other(format!(
                                "object {} missing from local payload backend",
                                op.object_id
                            )));
                        }
                        RemoteVisibility::Cancelled => {
                            return if self.cancel_upload_if_inode_deleted(op).await? {
                                Ok(SingleUploadOutcome::CancelledDeleted)
                            } else {
                                Ok(SingleUploadOutcome::Shutdown)
                            };
                        }
                    }
                } else {
                    if self.shutdown.deleted_inode_marked(op.ino) {
                        self.cancel_upload_for_deleted_inode(op).await?;
                        return Ok(SingleUploadOutcome::CancelledDeleted);
                    }
                    return Err(VfsError::Other(format!(
                        "object {} missing from local payload backend",
                        op.object_id
                    )));
                }
            }
        };

        let payload_len = raw_payload
            .as_ref()
            .map_or(op.payload_len, |payload| payload.bytes.len() as u64);
        let uploaded_checksum = if let Some(raw_payload) = raw_payload {
            match self
                .remote
                .upload_fragments(
                    op,
                    block_index,
                    raw_payload.bytes.clone(),
                    &fragment_keys,
                    upload_cancel_token,
                )
                .await
            {
                UploadPutOutcome::Uploaded(xxh64) => dirty_order
                    .zip(xxh64)
                    .map(|(order, checksum)| (order, raw_payload, checksum)),
                UploadPutOutcome::Cancelled => {
                    return if self.cancel_upload_if_inode_deleted(op).await? {
                        Ok(SingleUploadOutcome::CancelledDeleted)
                    } else {
                        Ok(SingleUploadOutcome::Shutdown)
                    };
                }
                UploadPutOutcome::Failed(error) => return Err(error),
            }
        } else {
            None
        };

        if self.cancel_upload_if_inode_deleted(op).await? {
            debug!(
                object_id = op.object_id,
                ino = op.ino,
                "process_upload canceled: inode deleted after remote put"
            );
            return Ok(SingleUploadOutcome::CancelledDeleted);
        }
        if upload_cancel_token.is_cancelled() {
            debug!(
                object_id = op.object_id,
                ino = op.ino,
                "process_upload continuing metadata reconciliation after post-PUT upload token cancellation"
            );
        }

        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_secs() as i64)
            .unwrap_or(0);
        let mut reconcile = self.reconcile_uploaded_object_metadata(op).await?;
        if reconcile.is_none() && !self.shutdown.uploader_shutdown_requested() {
            for _ in 0..POST_PUT_STALE_RECONCILE_ATTEMPTS {
                let shutdown_token = self.shutdown.shutdown_token();
                tokio::select! {
                    _ = shutdown_token.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(POST_PUT_STALE_RECONCILE_DELAY_MS)) => {}
                }
                if self.cancel_upload_if_inode_deleted(op).await? {
                    debug!(
                        object_id = op.object_id,
                        ino = op.ino,
                        "process_upload canceled: inode deleted during post-PUT metadata reconciliation"
                    );
                    return Ok(SingleUploadOutcome::CancelledDeleted);
                }
                reconcile = self.reconcile_uploaded_object_metadata(op).await?;
                if reconcile.is_some() {
                    break;
                }
            }
        }

        // Held from the final reference check through local payload removal.
        let mut _stale_gate = None;
        let (keep_local_object, finalize_content_epoch) = if let Some(reconcile) = reconcile {
            (
                reconcile.keep_local_object,
                reconcile.finalize_content_epoch,
            )
        } else {
            if self
                .protect_stale_upload_if_covered(op, None)
                .await?
                .protects_payload()
            {
                return Ok(SingleUploadOutcome::Requeued);
            }
            // Reattachment takes this gate itself, so the protect pass runs first.
            _stale_gate = Some(self.meta.enter_inode_upload_gate(op.ino).await);
            if let Some(attr) = self.meta.get_attr(op.ino).await?
                && self
                    .meta
                    .has_regular_file_overlay_object(op.ino, op.object_id)
                    .await?
            {
                self.requeue_stale_upload_at_epoch(op, attr.content_epoch);
                return Ok(SingleUploadOutcome::Requeued);
            }
            self.shutdown.record_canceled_stale_after_put(payload_len);
            self.meta
                .add_pending_deletion(op.object_id, timestamp)
                .await?;
            (false, op.content_epoch)
        };
        if self.local_payloads.clear_pending_eviction(op.object_id) {
            self.local_payloads.remove(op.object_id).await?;
        } else if keep_local_object {
            self.local_payloads
                .mark_uploaded(op.object_id, uploaded_checksum)
                .await?;
        } else {
            self.local_payloads.remove(op.object_id).await?;
        }
        self.local_payloads.remove_upload_hot(op.object_id).await?;
        if !keep_local_object {
            self.local_payloads
                .remove_upload_stage(op.object_id)
                .await?;
        }

        self.coordinator.complete_upload(op);

        // Publication must be queued before the best-effort incarnation refresh:
        // the refresh runs through the metadata executor and must not delay the
        // peer-visible transition after the upload has left the pending queue.
        self.policy
            .finalize_completed_upload_epoch(op.ino, finalize_content_epoch)
            .await;
        self.policy.refresh_incarnation_state(op.ino).await;
        self.policy.clear_upload_sticky_error(op.ino);
        self.policy
            .debug_pending_inode_state(op.ino, "upload_completed");

        debug!(
            object_id = op.object_id,
            elapsed_ms = t0.elapsed().as_millis() as u64,
            "background upload complete"
        );
        Ok(SingleUploadOutcome::Completed)
    }

    async fn reconcile_uploaded_object_metadata(
        &self,
        op: &PendingUpload,
    ) -> VfsResult<Option<UploadedObjectReconcile>> {
        // Marking reports whether the object is still referenced at that
        // epoch, so a separate presence check would only repeat the scan.
        if self
            .meta
            .mark_regular_file_overlay_object_uploaded_if_matches(
                op.ino,
                op.content_epoch,
                op.object_id,
            )
            .await?
        {
            return Ok(Some(UploadedObjectReconcile {
                keep_local_object: true,
                finalize_content_epoch: op.content_epoch,
            }));
        }

        if let Some(latest_attr) = self.meta.get_attr(op.ino).await?
            && latest_attr.content_epoch != op.content_epoch
            && self
                .meta
                .mark_regular_file_overlay_object_uploaded_if_matches(
                    op.ino,
                    latest_attr.content_epoch,
                    op.object_id,
                )
                .await?
        {
            return Ok(Some(UploadedObjectReconcile {
                keep_local_object: true,
                finalize_content_epoch: latest_attr.content_epoch,
            }));
        }

        if let Some(mapping) = op.file_mapping
            && let Some(rebased_epoch) = self
                .meta
                .reattach_uploaded_object_if_uncovered(
                    op.ino,
                    op.content_epoch,
                    op.object_id,
                    mapping,
                    self.block_size,
                )
                .await?
        {
            return Ok(Some(UploadedObjectReconcile {
                keep_local_object: true,
                finalize_content_epoch: rebased_epoch,
            }));
        }

        Ok(None)
    }

    async fn cancel_upload_if_inode_deleted(&self, op: &PendingUpload) -> VfsResult<bool> {
        if !self.shutdown.deleted_inode_marked(op.ino) {
            return Ok(false);
        }
        self.cancel_upload_for_deleted_inode(op).await?;
        self.shutdown.record_canceled_deleted();
        self.shutdown.maybe_clear_deleted_inode_marker(op.ino);
        Ok(true)
    }

    async fn cancel_upload_for_deleted_inode(&self, op: &PendingUpload) -> VfsResult<()> {
        let has_open_handles = self.local_payloads.open_handle_count(op.ino) > 0;
        if has_open_handles {
            self.local_payloads
                .record_deferred_deleted_local_payload(op.ino, op.object_id);
        } else {
            self.local_payloads
                .remove_upload_stage(op.object_id)
                .await?;
            self.local_payloads.remove(op.object_id).await?;
        }
        self.local_payloads.remove_upload_hot(op.object_id).await?;
        self.local_payloads.clear_pending_eviction(op.object_id);
        self.coordinator.cancel_upload(op);
        self.policy.refresh_incarnation_state(op.ino).await;
        self.policy
            .finalize_completed_upload_epoch(op.ino, op.content_epoch)
            .await;
        Ok(())
    }

    async fn cancel_stale_upload(&self, op: &PendingUpload) -> VfsResult<()> {
        // Deleting the payload is only safe once no overlay slice references
        // it, whichever epoch the inode has advanced to meanwhile. The gate
        // keeps a truncate rollback from re-referencing it before removal.
        let _gate = self.meta.enter_inode_upload_gate(op.ino).await;
        let still_referenced = self.meta.get_attr(op.ino).await?.is_some()
            && self
                .meta
                .has_regular_file_overlay_object(op.ino, op.object_id)
                .await?;
        if still_referenced {
            self.local_payloads.mark_upload_failed(op.object_id)?;
            self.local_payloads.clear_pending_eviction(op.object_id);
            self.coordinator.cancel_upload(op);
            self.shutdown.record_canceled_stale();
            return Ok(());
        }
        self.local_payloads
            .remove_upload_stage(op.object_id)
            .await?;
        self.local_payloads.remove_upload_hot(op.object_id).await?;
        self.local_payloads.remove(op.object_id).await?;
        self.local_payloads.clear_pending_eviction(op.object_id);
        self.coordinator.cancel_upload(op);
        self.shutdown.record_canceled_stale();
        Ok(())
    }

    async fn protect_stale_upload_if_covered(
        &self,
        op: &PendingUpload,
        prefetched_attr: Option<InodeAttr>,
    ) -> VfsResult<StaleUploadDisposition> {
        if let Some(attr) = match prefetched_attr {
            Some(attr) => Some(attr),
            None => self.meta.get_attr(op.ino).await?,
        } {
            // A size change can advance the epoch after `attr` was read, so
            // an epoch-matched scan would miss a payload the overlay still uses.
            if self
                .meta
                .has_regular_file_overlay_object(op.ino, op.object_id)
                .await?
            {
                // Requeue at the epoch current after the scan, not the earlier read.
                let content_epoch = self
                    .meta
                    .get_attr(op.ino)
                    .await?
                    .map_or(attr.content_epoch, |latest| latest.content_epoch);
                return Ok(self.requeue_stale_upload_at_epoch(op, content_epoch));
            }
        }

        if let Some(live_epoch) = self
            .policy
            .live_extent_epoch_for_object(op.ino, op.object_id)
            && live_epoch >= op.content_epoch
        {
            return Ok(self.requeue_stale_upload_at_epoch(op, live_epoch));
        }

        let Some(mapping) = op.file_mapping else {
            return Ok(StaleUploadDisposition::Uncovered);
        };
        let Some(rebased_epoch) = self
            .meta
            .reattach_uploaded_object_if_uncovered(
                op.ino,
                op.content_epoch,
                op.object_id,
                mapping,
                self.block_size,
            )
            .await?
        else {
            return Ok(StaleUploadDisposition::Uncovered);
        };

        Ok(self.requeue_stale_upload_at_epoch(op, rebased_epoch))
    }

    fn requeue_stale_upload_at_epoch(
        &self,
        op: &PendingUpload,
        content_epoch: u64,
    ) -> StaleUploadDisposition {
        let mut rebased = op.clone();
        rebased.content_epoch = content_epoch;
        rebased.retry_count = op.retry_count.saturating_add(1);
        let delay = self.upload_requeue_delay(&rebased);
        rebased.not_before_unix_ms =
            now_unix_millis().saturating_add(delay.as_millis().min(u128::from(u64::MAX)) as u64);
        if self.coordinator.requeue_rebased_upload(op, rebased.clone()) {
            self.shutdown.record_requeue();
            self.policy
                .debug_pending_inode_state(op.ino, "stale_upload_reattached_requeued");
            StaleUploadDisposition::Requeued
        } else {
            self.coordinator.submit_upload(&rebased);
            self.shutdown.record_requeue();
            self.policy
                .debug_pending_inode_state(op.ino, "stale_upload_covered_requeue_not_applied");
            StaleUploadDisposition::Requeued
        }
    }

    fn upload_requeue_delay(&self, op: &PendingUpload) -> Duration {
        let exp = op.retry_count.min(8);
        let base = self
            .upload_requeue_base
            .saturating_mul(2u32.saturating_pow(exp));
        let capped = base.min(self.upload_requeue_max);
        let jitter_max = (capped.as_millis() as u64 / 5).max(1);
        let jitter_seed = op.object_id ^ now_unix_millis();
        let jitter_ms = jitter_seed % jitter_max;
        capped.saturating_add(Duration::from_millis(jitter_ms))
    }

    fn requeue_after_terminal_cleanup_failure(&self, mut op: PendingUpload) -> UploadOutcome {
        op.retry_count = op.retry_count.saturating_add(1);
        let delay = self.upload_requeue_delay(&op);
        op.not_before_unix_ms =
            now_unix_millis().saturating_add(delay.as_millis().clamp(0, u64::MAX as u128) as u64);
        self.shutdown.record_requeue();
        if !self.shutdown.uploader_shutdown_requested() && !self.coordinator.requeue_upload(op) {
            error!("failed to requeue upload after terminal cleanup failure");
        }
        if self.shutdown.uploader_shutdown_requested() {
            UploadOutcome::Shutdown
        } else {
            UploadOutcome::Requeued
        }
    }
}

#[derive(Clone)]
struct VfsCachedStorePort {
    vfs: Arc<StudioVfs>,
}

impl CachedStorePort for VfsCachedStorePort {
    fn complete_upload(&self, op: &PendingUpload) {
        self.vfs.cached_store.complete_upload(op);
    }

    fn submit_upload(&self, op: &PendingUpload) {
        self.vfs.cached_store.submit_upload_with_payload(
            op.ino,
            op.offset,
            op.file_mapping,
            op.object_id,
            op.content_epoch,
            op.payload_len,
        );
    }

    fn requeue_upload(&self, op: PendingUpload) -> bool {
        self.vfs.cached_store.requeue_upload(op)
    }

    fn requeue_rebased_upload(&self, current: &PendingUpload, rebased: PendingUpload) -> bool {
        self.vfs
            .cached_store
            .requeue_rebased_upload(current, rebased)
    }

    fn cancel_upload(&self, op: &PendingUpload) {
        self.vfs.cached_store.cancel_upload(op);
    }
}

#[derive(Clone)]
struct VfsUploadLocalPayloadPort {
    vfs: Arc<StudioVfs>,
}

impl VfsUploadLocalPayloadPort {
    async fn acquire_upload_read_slot(
        &self,
        object_id: u64,
        payload_len: u64,
    ) -> VfsResult<Option<(OwnedSemaphorePermit, u64)>> {
        let _ = self
            .vfs
            .wait_for_foreground_reads_idle(FOREGROUND_UPLOAD_REREAD_YIELD)
            .await;
        if self.vfs.shutdown_requested() {
            return Ok(None);
        }
        let foreground_active = self
            .vfs
            .state
            .read
            .foreground_io_active(now_unix_millis(), self.vfs.upload_user_idle_grace);
        let foreground_cost = self
            .vfs
            .state
            .upload
            .upload_cache_io_foreground_cost
            .load(Ordering::Relaxed);
        let upload_io_cost = foreground_upload_reread_slot_cost(
            foreground_active,
            foreground_cost,
            self.vfs.upload_cache_io_slots_max,
        );
        let pacing_delay =
            foreground_upload_reread_pacing_delay(foreground_active, payload_len as usize);
        if !pacing_delay.is_zero() {
            tokio::time::sleep(pacing_delay).await;
        }
        let wait_started = Instant::now();
        let upload_io_permit = self
            .vfs
            .upload_cache_io_slots
            .clone()
            .acquire_many_owned(upload_io_cost)
            .await
            .map_err(|error| VfsError::QosFailure {
                stage: Cow::Borrowed("upload_cache_io_slots"),
                object_id,
                message: error.to_string(),
            })?;
        let wait_ns = wait_started.elapsed().as_nanos().clamp(0, u64::MAX as u128) as u64;
        Ok(Some((upload_io_permit, wait_ns)))
    }
}

impl UploadLocalPayloadPort for VfsUploadLocalPayloadPort {
    fn mark_uploading(&self, object_id: u64) -> VfsResult<Option<u64>> {
        self.vfs
            .local_payload_backend
            .mark_uploading_with_order(object_id)
            .map_err(VfsError::LocalPayload)
    }

    fn mark_upload_failed(&self, object_id: u64) -> VfsResult<()> {
        self.vfs
            .local_payload_backend
            .mark_upload_failed(object_id)
            .map_err(VfsError::LocalPayload)
    }

    async fn prepare_local_priority_read(&self, object_id: u64) -> VfsResult<()> {
        if self.vfs.upload_hot_get(object_id).is_some() {
            return Ok(());
        }
        if self.vfs.upload_stage_contains_async(object_id).await? {
            return Ok(());
        }
        match self
            .vfs
            .upload_stage_link_batch_async(vec![object_id])
            .await
        {
            Ok(()) if self.vfs.upload_stage_contains_async(object_id).await? => {
                return Ok(());
            }
            Ok(()) => {}
            Err(_) => {}
        }
        Ok(())
    }

    async fn read_for_upload(
        &self,
        object_id: u64,
        payload_len: u64,
    ) -> VfsResult<Option<UploadPayload>> {
        if let Some(hot_payload) = self.vfs.upload_hot_get(object_id) {
            self.vfs
                .state
                .upload
                .upload_local_payload_reads
                .fetch_add(1, Ordering::Relaxed);
            self.vfs
                .state
                .upload
                .upload_local_payload_read_bytes
                .fetch_add(hot_payload.len() as u64, Ordering::Relaxed);
            self.vfs
                .state
                .upload
                .upload_hot_payload_reads
                .fetch_add(1, Ordering::Relaxed);
            self.vfs
                .state
                .upload
                .upload_hot_payload_read_bytes
                .fetch_add(hot_payload.len() as u64, Ordering::Relaxed);
            return Ok(Some(UploadPayload {
                bytes: hot_payload,
                from_indexed_file: false,
            }));
        }
        let Some((upload_io_permit, wait_ns)) = self
            .acquire_upload_read_slot(object_id, payload_len)
            .await?
        else {
            return Ok(None);
        };
        let staged_payload = self.vfs.upload_stage_get_async(object_id).await?;
        if let Some(staged_payload) = staged_payload {
            drop(upload_io_permit);
            self.vfs
                .state
                .upload
                .upload_local_payload_reads
                .fetch_add(1, Ordering::Relaxed);
            self.vfs
                .state
                .upload
                .upload_local_payload_read_bytes
                .fetch_add(staged_payload.len() as u64, Ordering::Relaxed);
            self.vfs
                .state
                .upload
                .upload_staged_payload_reads
                .fetch_add(1, Ordering::Relaxed);
            self.vfs
                .state
                .upload
                .upload_staged_payload_read_bytes
                .fetch_add(staged_payload.len() as u64, Ordering::Relaxed);
            return Ok(Some(UploadPayload {
                bytes: staged_payload,
                from_indexed_file: false,
            }));
        }
        let read_started = Instant::now();
        let read_result = self
            .vfs
            .payload_store_get_for_upload_async(object_id)
            .await?;
        let read_ns = read_started.elapsed().as_nanos().clamp(0, u64::MAX as u128) as u64;
        drop(upload_io_permit);

        self.vfs
            .state
            .upload
            .upload_fallback_wait_ns
            .fetch_add(wait_ns, Ordering::Relaxed);
        self.vfs
            .state
            .upload
            .upload_fallback_wait_max_ns
            .fetch_max(wait_ns, Ordering::Relaxed);
        self.vfs
            .state
            .upload
            .upload_fallback_read_ns
            .fetch_add(read_ns, Ordering::Relaxed);
        self.vfs
            .state
            .upload
            .upload_fallback_read_max_ns
            .fetch_max(read_ns, Ordering::Relaxed);
        self.vfs
            .state
            .upload
            .upload_fallback_rereads
            .fetch_add(1, Ordering::Relaxed);
        if let Some(payload) = &read_result {
            self.vfs
                .state
                .upload
                .upload_local_payload_reads
                .fetch_add(1, Ordering::Relaxed);
            self.vfs
                .state
                .upload
                .upload_local_payload_read_bytes
                .fetch_add(payload.len() as u64, Ordering::Relaxed);
            self.vfs
                .state
                .upload
                .upload_fallback_reread_bytes
                .fetch_add(payload.len() as u64, Ordering::Relaxed);
        } else {
            self.vfs
                .state
                .upload
                .upload_fallback_reread_cache_misses
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(read_result.map(|bytes| UploadPayload {
            bytes,
            from_indexed_file: true,
        }))
    }

    async fn remove(&self, object_id: u64) -> VfsResult<()> {
        self.vfs.payload_store_remove_async(object_id).await
    }

    async fn mark_uploaded(
        &self,
        object_id: u64,
        checksum: Option<(u64, UploadPayload, u64)>,
    ) -> VfsResult<()> {
        let verified = if let Some((order, payload, xxh64)) = checksum {
            let payload_len = payload.bytes.len() as u64;
            // A staged hard link can still name the old file after an indexed replacement.
            let matches = if payload.from_indexed_file {
                true
            } else if let Ok(Some((_permit, _))) =
                self.acquire_upload_read_slot(object_id, payload_len).await
            {
                self.vfs
                    .payload_store_get_for_upload_async(object_id)
                    .await
                    .is_ok_and(|indexed| indexed.as_ref() == Some(&payload.bytes))
            } else {
                false
            };
            matches.then_some((order, payload_len, xxh64))
        } else {
            None
        };
        self.vfs
            .payload_store_mark_uploaded_async(object_id, verified)
            .await
    }

    async fn remove_upload_hot(&self, object_id: u64) -> VfsResult<()> {
        self.vfs.upload_hot_remove(object_id);
        Ok(())
    }

    async fn remove_upload_stage(&self, object_id: u64) -> VfsResult<()> {
        self.vfs.upload_stage_remove_async(object_id).await
    }

    fn open_handle_count(&self, ino: Ino) -> usize {
        self.vfs.handle_table.open_count(ino) as usize
    }

    fn record_deferred_deleted_local_payload(&self, ino: Ino, object_id: u64) {
        self.vfs
            .record_deferred_deleted_local_payload(ino, object_id);
    }

    fn clear_pending_eviction(&self, object_id: u64) -> bool {
        self.vfs
            .state
            .upload
            .pending_evictions
            .lock()
            .remove(&object_id)
    }
}

#[derive(Clone)]
struct VfsUploadMetaPort {
    vfs: Arc<StudioVfs>,
}

struct UploadCompletionDrainGuard<'a> {
    draining: &'a std::sync::atomic::AtomicBool,
    armed: bool,
}

impl UploadCompletionDrainGuard<'_> {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for UploadCompletionDrainGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.draining.store(false, Ordering::Release);
        }
    }
}

/// Per-object overlay queries that concurrent upload workers coalesce into one
/// metadata call per `(ino, expected_epoch)`, so a fragmented file costs one
/// overlay scan per batch instead of one per object.
#[derive(Clone, Copy)]
enum OverlayObjectBatchKind {
    /// Pre-PUT check that the object is still referenced (read-only).
    Presence,
    /// Post-PUT upload completion (write transaction).
    Completion,
}

impl OverlayObjectBatchKind {
    fn label(self) -> &'static str {
        match self {
            Self::Presence => "upload presence",
            Self::Completion => "upload completion",
        }
    }
}

impl VfsUploadMetaPort {
    fn overlay_object_batch(
        &self,
        kind: OverlayObjectBatchKind,
    ) -> (
        &tokio::sync::Mutex<super::super::UploadCompletionBatch>,
        &std::sync::atomic::AtomicBool,
    ) {
        let upload = &self.vfs.state.upload;
        match kind {
            OverlayObjectBatchKind::Presence => (
                &upload.overlay_presence_batch,
                &upload.overlay_presence_draining,
            ),
            OverlayObjectBatchKind::Completion => (
                &upload.upload_completion_batch,
                &upload.upload_completion_draining,
            ),
        }
    }

    /// Queues one object; the first caller to find the batch idle drains it.
    async fn run_overlay_object_batched(
        &self,
        kind: OverlayObjectBatchKind,
        ino: Ino,
        expected_epoch: u64,
        object_id: u64,
    ) -> VfsResult<bool> {
        let (batch, draining) = self.overlay_object_batch(kind);
        let (result_tx, result_rx) = tokio::sync::oneshot::channel();
        let should_drain = {
            let mut batch = batch.lock().await;
            batch
                .pending
                .push(super::super::UploadCompletionBatchEntry {
                    ino,
                    expected_epoch,
                    object_id,
                    result_tx,
                });
            draining
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        };
        if should_drain {
            self.drain_overlay_object_batch(kind).await;
        }
        result_rx
            .await
            .map_err(|_| VfsError::Other(format!("{} batch result was dropped", kind.label())))?
    }

    async fn drain_overlay_object_batch(&self, kind: OverlayObjectBatchKind) {
        let (batch, draining) = self.overlay_object_batch(kind);
        let mut guard = UploadCompletionDrainGuard {
            draining,
            armed: true,
        };
        loop {
            tokio::task::yield_now().await;
            let entries = {
                let mut batch = batch.lock().await;
                if batch.pending.is_empty() {
                    draining.store(false, Ordering::Release);
                    guard.disarm();
                    return;
                }
                std::mem::take(&mut batch.pending)
            };

            let mut groups: BTreeMap<(Ino, u64), Vec<super::super::UploadCompletionBatchEntry>> =
                BTreeMap::new();
            for entry in entries {
                groups
                    .entry((entry.ino, entry.expected_epoch))
                    .or_default()
                    .push(entry);
            }

            for ((ino, expected_epoch), entries) in groups {
                let object_ids: Vec<u64> = entries.iter().map(|entry| entry.object_id).collect();
                let result = match kind {
                    OverlayObjectBatchKind::Presence => {
                        self.regular_file_overlay_objects_if_match(ino, expected_epoch, &object_ids)
                            .await
                    }
                    OverlayObjectBatchKind::Completion => {
                        self.mark_regular_file_overlay_objects_uploaded_if_match(
                            ino,
                            expected_epoch,
                            &object_ids,
                        )
                        .await
                    }
                };
                match result {
                    Ok(matched) => {
                        let matched: HashSet<u64> = matched.into_iter().collect();
                        for entry in entries {
                            let _ = entry.result_tx.send(Ok(matched.contains(&entry.object_id)));
                        }
                    }
                    Err(error) => {
                        let error = error.to_string();
                        for entry in entries {
                            let _ = entry.result_tx.send(Err(VfsError::Other(error.clone())));
                        }
                    }
                }
            }
        }
    }
}

fn upload_inode_attr(result: VfsResult<InodeAttr>) -> VfsResult<Option<InodeAttr>> {
    // Returning None authorizes removal of the only local copy.
    match result {
        Ok(attr) => Ok(Some(attr)),
        Err(VfsError::Meta(studiofs_meta::MetaError::InodeNotFound(_))) => Ok(None),
        Err(error) => Err(error),
    }
}

impl UploadMetaPort for VfsUploadMetaPort {
    async fn get_attr(&self, ino: Ino) -> VfsResult<Option<InodeAttr>> {
        let meta = self.vfs.meta.clone();
        upload_inode_attr(
            run_meta_maintenance(meta, move |engine: Arc<dyn VfsMeta>| engine.get_attr(ino)).await,
        )
    }

    type InodeUploadGate = super::super::file_session::FileSessionCleanup;

    async fn enter_inode_upload_gate(&self, ino: Ino) -> Self::InodeUploadGate {
        let cleanup = self.vfs.file_session_cleanup(ino);
        let permit = self
            .vfs
            .state
            .file_session
            .enter_op(ino, FileSessionOperation::Upload)
            .await;
        cleanup.with_permit(permit)
    }

    async fn has_regular_file_overlay_object(&self, ino: Ino, object_id: u64) -> VfsResult<bool> {
        let meta = self.vfs.meta.clone();
        let object_ids = run_meta_maintenance(meta, move |engine: Arc<dyn VfsMeta>| {
            engine.get_regular_file_overlay_object_ids(ino)
        })
        .await?;
        Ok(object_ids.contains(&object_id))
    }

    async fn has_regular_file_overlay_object_if_matches(
        &self,
        ino: Ino,
        expected_epoch: u64,
        object_id: u64,
    ) -> VfsResult<bool> {
        self.run_overlay_object_batched(
            OverlayObjectBatchKind::Presence,
            ino,
            expected_epoch,
            object_id,
        )
        .await
    }

    async fn regular_file_overlay_objects_if_match(
        &self,
        ino: Ino,
        expected_epoch: u64,
        object_ids: &[u64],
    ) -> VfsResult<Vec<u64>> {
        if object_ids.is_empty() {
            return Ok(Vec::new());
        }
        let meta = self.vfs.meta.clone();
        let object_ids = object_ids.to_vec();
        run_meta_maintenance(meta, move |engine: Arc<dyn VfsMeta>| {
            engine.regular_file_overlay_objects_if_match(ino, expected_epoch, &object_ids)
        })
        .await
    }

    async fn mark_regular_file_overlay_object_uploaded_if_matches(
        &self,
        ino: Ino,
        expected_epoch: u64,
        object_id: u64,
    ) -> VfsResult<bool> {
        self.run_overlay_object_batched(
            OverlayObjectBatchKind::Completion,
            ino,
            expected_epoch,
            object_id,
        )
        .await
    }

    async fn mark_regular_file_overlay_objects_uploaded_if_match(
        &self,
        ino: Ino,
        expected_epoch: u64,
        object_ids: &[u64],
    ) -> VfsResult<Vec<u64>> {
        if object_ids.is_empty() {
            return Ok(Vec::new());
        }
        let meta = self.vfs.meta.clone();
        let object_ids = object_ids.to_vec();
        run_meta_maintenance(meta, move |engine: Arc<dyn VfsMeta>| {
            engine.mark_regular_file_overlay_objects_uploaded_if_match(
                ino,
                expected_epoch,
                &object_ids,
            )
        })
        .await
    }

    async fn reattach_uploaded_object_if_uncovered(
        &self,
        ino: Ino,
        content_epoch: u64,
        object_id: u64,
        mapping: ObjectFileMapping,
        block_size: u32,
    ) -> VfsResult<Option<u64>> {
        let offset = mapping.file_offset;
        let payload_len = mapping.len;
        if payload_len == 0 {
            return Ok(None);
        }
        let (Some(end_offset), Some(object_file_offset)) = (
            offset.checked_add(payload_len),
            offset.checked_sub(mapping.object_offset),
        ) else {
            return Ok(None);
        };
        let session = self.enter_inode_upload_gate(ino).await;
        let meta = self.vfs.meta.clone();
        run_meta_maintenance(meta, move |engine: Arc<dyn VfsMeta>| {
            // Cancellation must not release the gate before the blocking mutation finishes.
            let _session = session;
            let latest_attr = match engine.get_attr(ino) {
                Ok(attr) => attr,
                Err(studiofs_meta::MetaError::InodeNotFound(_)) => return Ok(None),
                Err(error) => return Err(error),
            };
            if latest_attr.kind != FileType::RegularFile {
                return Ok(None);
            }
            let can_restore_stale_sparse_growth =
                latest_attr.size < end_offset && latest_attr.content_epoch < content_epoch;
            if latest_attr.size < end_offset && !can_restore_stale_sparse_growth {
                return Ok(None);
            }

            let spans = engine.lookup_regular_file_slices(ino, offset, payload_len)?;
            if content_epoch <= latest_attr.content_epoch
                && uploaded_object_is_current(&spans, object_id)
            {
                // A later epoch already carries this object, so the upload
                // only has to be recorded there. Rewriting it would advance
                // redb past the dirty attr, pending incarnation and open
                // handles, and a later commit would clip their accepted EOF.
                engine.mark_regular_file_overlay_object_uploaded_if_matches(
                    ino,
                    latest_attr.content_epoch,
                    object_id,
                )?;
                return Ok(Some(latest_attr.content_epoch));
            }
            let chunk_slices =
                match uploaded_object_reattach_slices(&spans, object_id, mapping, block_size) {
                    Some(chunk_slices) => chunk_slices,
                    None if can_restore_stale_sparse_growth => {
                        let mut chunk_slices = BTreeMap::new();
                        append_uploaded_object_reattach_slices(
                            &mut chunk_slices,
                            object_id,
                            object_file_offset,
                            offset,
                            end_offset,
                            block_size,
                        )
                        .ok_or_else(|| {
                            studiofs_meta::MetaError::Storage(
                                "failed to rebuild stale sparse upload slices".to_string(),
                            )
                        })?;
                        chunk_slices.into_iter().collect()
                    }
                    None => return Ok(None),
                };

            let mut rebased_attr = latest_attr;
            if can_restore_stale_sparse_growth {
                rebased_attr.size = rebased_attr.size.max(end_offset);
            }
            let rebased_epoch = if content_epoch > rebased_attr.content_epoch {
                content_epoch
            } else {
                let Some(next_epoch) = rebased_attr.content_epoch.checked_add(1) else {
                    return Ok(None);
                };
                next_epoch
            };
            rebased_attr.content_epoch = rebased_epoch;
            rebased_attr.touch_mtime();

            let applied = engine.flush_regular_file_overlay_slices_with_attr(
                ino,
                &chunk_slices,
                Some(&rebased_attr),
            )?;
            Ok(applied.map(|attr| attr.content_epoch))
        })
        .await
    }

    async fn add_pending_deletion(&self, object_id: u64, timestamp: i64) -> VfsResult<()> {
        let meta = self.vfs.meta.clone();
        run_meta_maintenance(meta, move |engine: Arc<dyn VfsMeta>| {
            engine.add_pending_deletion(object_id, timestamp)
        })
        .await
    }
}

// The ledger remains a pre/post-PUT fence, but concurrent object workers share
// each PG transaction instead of paying one transaction per object.
const UPLOAD_LEDGER_BATCH_MAX_REQUESTS: usize = 128;
const UPLOAD_LEDGER_BATCH_DELAY: Duration = Duration::from_millis(1);

struct UploadLedgerBatchRequest {
    entries: Vec<UploadedFragmentLedgerEntry>,
    result: oneshot::Sender<Result<(), Arc<VfsError>>>,
}

#[derive(Default)]
struct UploadLedgerBatchInner {
    queue: VecDeque<UploadLedgerBatchRequest>,
    draining: bool,
}

struct UploadLedgerBatchQueue {
    inner: parking_lot::Mutex<UploadLedgerBatchInner>,
}

#[derive(Clone, Copy)]
enum UploadLedgerBatchOperation {
    Begin,
    Confirm,
}

fn take_upload_ledger_batch(inner: &mut UploadLedgerBatchInner) -> Vec<UploadLedgerBatchRequest> {
    let take = UPLOAD_LEDGER_BATCH_MAX_REQUESTS.min(inner.queue.len());
    inner.queue.drain(..take).collect()
}

struct UploadLedgerDrainGuard<'a> {
    queue: &'a UploadLedgerBatchQueue,
    armed: bool,
}

impl Drop for UploadLedgerDrainGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut inner = self.queue.inner.lock();
            inner.draining = false;
            // Wake followers even when their leader is cancelled during the batch delay.
            inner.queue.clear();
        }
    }
}

async fn drain_upload_ledger_batch_queue(
    queue: Arc<UploadLedgerBatchQueue>,
    meta: MetaExecutor<dyn VfsMeta>,
    operation: UploadLedgerBatchOperation,
) {
    let mut guard = UploadLedgerDrainGuard {
        queue: &queue,
        armed: true,
    };
    loop {
        tokio::time::sleep(UPLOAD_LEDGER_BATCH_DELAY).await;
        let requests = {
            let mut inner = queue.inner.lock();
            let requests = take_upload_ledger_batch(&mut inner);
            if requests.is_empty() {
                inner.draining = false;
                guard.armed = false;
                return;
            }
            requests
        };
        let entries = requests
            .iter()
            .flat_map(|request| request.entries.iter().cloned())
            .collect::<Vec<_>>();
        let result =
            run_meta_maintenance(
                meta.clone(),
                move |engine: Arc<dyn VfsMeta>| match operation {
                    UploadLedgerBatchOperation::Begin => engine.begin_fragment_uploads(&entries),
                    UploadLedgerBatchOperation::Confirm => {
                        engine.confirm_fragment_uploads(&entries)
                    }
                },
            )
            .await
            .map_err(Arc::new);
        for request in requests {
            let _ = request.result.send(result.clone());
        }
    }
}

#[derive(Clone)]
struct UploadLedgerBatcher {
    begin: Arc<UploadLedgerBatchQueue>,
    confirm: Arc<UploadLedgerBatchQueue>,
}

impl UploadLedgerBatcher {
    fn new() -> Self {
        Self {
            begin: Arc::new(UploadLedgerBatchQueue {
                inner: parking_lot::Mutex::new(UploadLedgerBatchInner::default()),
            }),
            confirm: Arc::new(UploadLedgerBatchQueue {
                inner: parking_lot::Mutex::new(UploadLedgerBatchInner::default()),
            }),
        }
    }

    async fn submit(
        queue: &Arc<UploadLedgerBatchQueue>,
        meta: MetaExecutor<dyn VfsMeta>,
        entries: Vec<UploadedFragmentLedgerEntry>,
        operation: UploadLedgerBatchOperation,
        operation_name: &'static str,
    ) -> VfsResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let (result_sender, result_receiver) = oneshot::channel();
        let should_spawn = {
            let mut inner = queue.inner.lock();
            inner.queue.push_back(UploadLedgerBatchRequest {
                entries,
                result: result_sender,
            });
            if inner.draining {
                false
            } else {
                inner.draining = true;
                true
            }
        };
        if should_spawn {
            let queue = Arc::clone(queue);
            drain_upload_ledger_batch_queue(queue, meta, operation).await;
        }
        match result_receiver.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(clone_upload_ledger_error(&error)),
            Err(_) => Err(VfsError::Other(format!(
                "upload ledger {operation_name} batcher stopped"
            ))),
        }
    }

    async fn begin(
        &self,
        meta: MetaExecutor<dyn VfsMeta>,
        entries: Vec<UploadedFragmentLedgerEntry>,
    ) -> VfsResult<()> {
        Self::submit(
            &self.begin,
            meta,
            entries,
            UploadLedgerBatchOperation::Begin,
            "begin",
        )
        .await
    }

    async fn confirm(
        &self,
        meta: MetaExecutor<dyn VfsMeta>,
        entries: Vec<UploadedFragmentLedgerEntry>,
    ) -> VfsResult<()> {
        Self::submit(
            &self.confirm,
            meta,
            entries,
            UploadLedgerBatchOperation::Confirm,
            "confirm",
        )
        .await
    }
}

fn clone_upload_ledger_error(error: &VfsError) -> VfsError {
    match error {
        VfsError::Meta(error) => VfsError::Meta(error.clone()),
        _ => VfsError::Other(error.to_string()),
    }
}

#[derive(Clone)]
struct VfsRemoteUploadPort {
    vfs: Arc<StudioVfs>,
    ledger_batcher: UploadLedgerBatcher,
    ledger_volume_id: Arc<AsyncMutex<Option<studiofs_meta::snapshot::VolumeId>>>,
}

impl VfsRemoteUploadPort {
    async fn ledger_volume_id(&self) -> VfsResult<studiofs_meta::snapshot::VolumeId> {
        let mut cached = self.ledger_volume_id.lock().await;
        if let Some(volume_id) = *cached {
            return Ok(volume_id);
        }
        let volume_id = run_meta_maintenance(self.vfs.meta.clone(), |engine: Arc<dyn VfsMeta>| {
            engine.fragment_ledger_volume_id()
        })
        .await?;
        *cached = Some(volume_id);
        Ok(volume_id)
    }

    fn whole_payload_checksum(
        raw_len: usize,
        fragments: &[studiofs_data::store::PreparedPayload],
    ) -> Option<u64> {
        match fragments {
            [fragment] if raw_len <= CLOUD_FRAGMENT_SIZE => Some(fragment.payload_xxh64()),
            _ => None,
        }
    }

    fn slice_fragments(raw_payload: Bytes) -> Vec<Bytes> {
        let mut fragments = Vec::with_capacity(CLOUD_FRAGMENT_COUNT);
        for fragment_index in 0..CLOUD_FRAGMENT_COUNT {
            let start = fragment_index * CLOUD_FRAGMENT_SIZE;
            let end = (start + CLOUD_FRAGMENT_SIZE).min(raw_payload.len());
            let fragment_payload = if start < raw_payload.len() {
                raw_payload.slice(start..end)
            } else {
                Bytes::new()
            };
            fragments.push(fragment_payload);
        }
        fragments
    }
}

impl RemoteUploadPort for VfsRemoteUploadPort {
    fn adaptive_penalty_ms(&self) -> u64 {
        self.vfs.upload_scheduler.adaptive_penalty_ms()
    }

    fn upload_admission_delay(&self, adaptive_penalty: Duration) -> Duration {
        adaptive_penalty
    }

    fn fragment_keys(&self, object_id: u64) -> Vec<String> {
        format_object_fragment_keys(&self.vfs.data_prefix, object_id).into()
    }

    async fn all_fragments_visible(
        &self,
        op: &PendingUpload,
        fragment_keys: &[String],
        cancel_token: &CancellationToken,
    ) -> RemoteVisibility {
        let checks = fragment_keys.iter().map(|key| {
            let key = key.clone();
            let cancel_token = cancel_token.clone();
            async move {
                let result = run_with_timeout_or_cancel(
                    &cancel_token,
                    crate::vfs::REMOTE_OBJECT_IO_TIMEOUT,
                    self.vfs.fetch_scheduler.data_store().exists(&key),
                )
                .await;
                (key, result)
            }
        });
        let results = join_all(checks).await;
        let mut all_visible = true;
        for (key, result) in results {
            match result {
                TimeoutOrCancel::Completed(Ok(true)) => {}
                TimeoutOrCancel::Completed(Ok(false)) => {
                    all_visible = false;
                    break;
                }
                TimeoutOrCancel::Completed(Err(error)) => {
                    all_visible = false;
                    debug!(
                        object_id = op.object_id,
                        key,
                        error = %error,
                        retry_count = op.retry_count,
                        "upload reconcile: remote exists() check failed, falling back to upload"
                    );
                    break;
                }
                TimeoutOrCancel::TimedOut => {
                    all_visible = false;
                    debug!(
                        object_id = op.object_id,
                        key,
                        retry_count = op.retry_count,
                        "upload reconcile: remote exists() check timed out, falling back to upload"
                    );
                    break;
                }
                TimeoutOrCancel::Cancelled => return RemoteVisibility::Cancelled,
            }
        }

        if all_visible {
            RemoteVisibility::Visible
        } else {
            RemoteVisibility::NotVisible
        }
    }

    async fn upload_fragments(
        &self,
        op: &PendingUpload,
        block_index: u32,
        raw_payload: Bytes,
        fragment_keys: &[String],
        cancel_token: &CancellationToken,
    ) -> UploadPutOutcome {
        let Some(_transit_credit) = self
            .vfs
            .transit_memory_budget
            .acquire_background_cancelable(raw_payload.len().max(1), cancel_token)
            .await
        else {
            return UploadPutOutcome::Cancelled;
        };
        let volume_id = match self.ledger_volume_id().await {
            Ok(volume_id) => volume_id,
            Err(error) => return UploadPutOutcome::Failed(error),
        };
        let object_id = op.object_id;
        let raw_len = raw_payload.len();
        let raw_fragments = Self::slice_fragments(raw_payload);
        if cancel_token.is_cancelled() {
            return UploadPutOutcome::Cancelled;
        }
        let prepared_results = join_all(fragment_keys.iter().zip(raw_fragments).enumerate().map(
            |(fragment_index, (key, fragment_payload))| async move {
                let prepared = self
                    .vfs
                    .upload_scheduler
                    .prepare(key, fragment_payload)
                    .await
                    .map_err(|error| (fragment_index, key.clone(), error))?;
                Ok::<_, (usize, String, crate::upload::UploadError)>((key.clone(), prepared))
            },
        ))
        .await;
        if cancel_token.is_cancelled() {
            return UploadPutOutcome::Cancelled;
        }
        let mut prepared_fragments = Vec::with_capacity(fragment_keys.len());
        let mut prepared_keys = Vec::with_capacity(fragment_keys.len());
        for result in prepared_results {
            match result {
                Ok((key, prepared)) => {
                    prepared_keys.push(key);
                    prepared_fragments.push(prepared);
                }
                Err((fragment_index, key, error)) => {
                    return UploadPutOutcome::Failed(VfsError::Other(format!(
                        "fragment upload preparation failed (idx={fragment_index}, key={key}): {error}"
                    )));
                }
            }
        }
        let mut fragment_uploads = Vec::with_capacity(prepared_fragments.len());
        let mut ledger_entries = Vec::with_capacity(prepared_fragments.len());
        let checksum = Self::whole_payload_checksum(raw_len, &prepared_fragments);
        for (fragment_index, (key, prepared)) in prepared_keys
            .into_iter()
            .zip(prepared_fragments)
            .enumerate()
        {
            let entry = UploadedFragmentLedgerEntry {
                volume_id,
                object_id,
                fragment_index: fragment_index as u32,
                object_key: key.clone(),
                expected_byte_length: prepared.plaintext_len() as u64,
                expected_sha256: prepared.stfs_sha256(),
            };
            ledger_entries.push(entry.clone());
            fragment_uploads.push((key, prepared, entry));
        }
        if let Err(error) = self
            .ledger_batcher
            .begin(self.vfs.meta.clone(), ledger_entries)
            .await
        {
            return UploadPutOutcome::Failed(error);
        }
        let uploads = fragment_uploads.into_iter().enumerate().map(
            |(fragment_index, (key, prepared, entry))| {
                let cancel_token = cancel_token.clone();
                async move {
                    let err_key = key.clone();
                    if cancel_token.is_cancelled() {
                        return Err((fragment_index, err_key, None));
                    }
                    if let Err(error) = self
                        .vfs
                        .upload_scheduler
                        .put_prepared(&key, prepared, &cancel_token)
                        .await
                    {
                        return match error {
                            crate::upload::UploadError::Cancelled => {
                                Err((fragment_index, err_key, None))
                            }
                            error => Err((
                                fragment_index,
                                err_key,
                                Some(format!("fragment upload failed: {error}")),
                            )),
                        };
                    }
                    Ok((fragment_index, entry))
                }
            },
        );
        let done = join_all(uploads).await;

        let mut first_error = None;
        let mut saw_cancel = false;
        let mut confirmed_entries = Vec::new();
        for result in done {
            match result {
                Ok((fragment_index, entry)) => {
                    let key = entry.object_key.clone();
                    debug!(
                        ino = op.ino,
                        object_id = op.object_id,
                        block_index,
                        fragment_index,
                        key,
                        "process_upload fragment put completed"
                    );
                    confirmed_entries.push(entry);
                }
                Err((_, _, None)) => {
                    saw_cancel = true;
                }
                Err((fragment_index, key, Some(error))) => {
                    if first_error.is_none() {
                        first_error = Some((fragment_index, key, error));
                    }
                }
            }
        }
        let confirmation_error = if confirmed_entries.is_empty() {
            None
        } else {
            self.ledger_batcher
                .confirm(self.vfs.meta.clone(), confirmed_entries)
                .await
                .err()
        };
        if saw_cancel {
            return UploadPutOutcome::Cancelled;
        }
        if let Some((fragment_index, key, error)) = first_error {
            return UploadPutOutcome::Failed(VfsError::Other(format!(
                "fragment upload failed (idx={fragment_index}, key={key}): {error}"
            )));
        }
        if let Some(error) = confirmation_error {
            return UploadPutOutcome::Failed(VfsError::Other(format!(
                "fragment upload ledger confirmation failed: {error}"
            )));
        }
        UploadPutOutcome::Uploaded(checksum)
    }
}

#[derive(Clone)]
struct VfsUploadShutdownPort {
    vfs: Arc<StudioVfs>,
}

impl UploadShutdownPort for VfsUploadShutdownPort {
    fn uploader_shutdown_requested(&self) -> bool {
        self.vfs.uploader_shutdown_requested()
    }

    fn shutdown_token(&self) -> CancellationToken {
        self.vfs.state.shutdown.uploader_shutdown_token.clone()
    }

    fn uploader_cancel_token_for_inode(&self, ino: Ino) -> CancellationToken {
        self.vfs.uploader_cancel_token_for_inode(ino)
    }

    fn maybe_release_upload_cancel_token(&self, ino: Ino) {
        self.vfs.maybe_release_upload_cancel_token(ino);
    }

    fn deleted_inode_marked(&self, ino: Ino) -> bool {
        self.vfs.state.upload.deleted_inodes.lock().contains(&ino)
    }

    fn maybe_clear_deleted_inode_marker(&self, ino: Ino) {
        self.vfs.maybe_clear_deleted_inode_marker(ino);
    }

    fn record_canceled_deleted(&self) {
        self.vfs
            .state
            .upload
            .upload_canceled_deleted
            .fetch_add(1, Ordering::Relaxed);
    }

    fn record_canceled_stale(&self) {
        self.vfs
            .state
            .upload
            .upload_canceled_stale
            .fetch_add(1, Ordering::Relaxed);
        self.vfs
            .state
            .upload
            .upload_canceled_stale_before_put
            .fetch_add(1, Ordering::Relaxed);
    }

    fn record_canceled_stale_after_put(&self, bytes_uploaded: u64) {
        self.vfs
            .state
            .upload
            .upload_canceled_stale
            .fetch_add(1, Ordering::Relaxed);
        self.vfs
            .state
            .upload
            .upload_canceled_stale_after_put
            .fetch_add(1, Ordering::Relaxed);
        self.vfs
            .state
            .upload
            .upload_canceled_stale_after_put_bytes
            .fetch_add(bytes_uploaded, Ordering::Relaxed);
    }

    fn record_requeue(&self) {
        self.vfs
            .state
            .upload
            .upload_requeues
            .fetch_add(1, Ordering::Relaxed);
    }
}

#[derive(Clone)]
struct VfsUploadPolicyPort {
    vfs: Arc<StudioVfs>,
}

impl UploadPolicyPort for VfsUploadPolicyPort {
    fn is_invalid_regular_file_graph_error(&self, error: &VfsError) -> bool {
        StudioVfs::is_invalid_regular_file_graph_error(error)
    }

    async fn invalid_regular_file_graph_attr_size(&self, ino: Ino) -> u64 {
        let meta = self.vfs.meta.clone();
        run_meta_maintenance(meta, move |engine: Arc<dyn VfsMeta>| engine.get_attr(ino))
            .await
            .ok()
            .map(|attr| attr.size)
            .unwrap_or(0)
    }

    fn quarantine_invalid_regular_file_graph(&self, ino: Ino, size: u64, error: &VfsError) {
        self.vfs
            .quarantine_invalid_regular_file_graph(ino, size, error);
    }

    fn mark_upload_sticky_error(&self, ino: Ino, error: &VfsError) {
        self.vfs.mark_upload_sticky_error(ino, error);
    }

    fn clear_upload_sticky_error(&self, ino: Ino) {
        self.vfs.clear_upload_sticky_error(ino);
    }

    fn debug_pending_inode_state(&self, ino: Ino, event: &'static str) {
        self.vfs.debug_pending_inode_state(ino, event);
    }

    fn live_extent_epoch_for_object(&self, ino: Ino, object_id: u64) -> Option<u64> {
        self.vfs.live_extent_epoch_for_object(ino, object_id)
    }

    async fn refresh_incarnation_state(&self, ino: Ino) {
        let meta = self.vfs.meta.clone();
        match run_meta_maintenance(meta, move |engine: Arc<dyn VfsMeta>| engine.get_attr(ino)).await
        {
            Ok(attr) => {
                self.vfs
                    .refresh_inode_incarnation_state_from_attr(ino, &attr);
            }
            Err(error) if StudioVfs::is_inode_not_found_error(&error, ino) => {
                self.vfs.clear_inode_incarnation(ino);
            }
            Err(error) => {
                warn!(
                    ino,
                    error = %error,
                    "failed to refresh inode incarnation state after upload; retaining pending finalization"
                );
            }
        }
    }

    async fn finalize_completed_upload_epoch(&self, ino: Ino, content_epoch: u64) {
        if self.vfs.shutdown_requested() {
            return;
        }
        if self.vfs.inode_has_pending_uploads(ino) {
            // Keep the ticket alive while sibling uploads are pending. The finalizer
            // may have consumed the previous ticket before returning WaitingForUploads;
            // the last upload completion must retain the remote-visibility fence.
            self.vfs.queue_epoch_finalization(ino, content_epoch);
            return;
        }
        self.vfs.queue_epoch_finalization(ino, content_epoch);
    }
}

#[derive(Clone)]
pub(crate) struct UploadLifecycleWorker {
    vfs: Arc<StudioVfs>,
    processor: UploadProcessor<
        VfsCachedStorePort,
        VfsUploadLocalPayloadPort,
        VfsUploadMetaPort,
        VfsRemoteUploadPort,
        VfsUploadShutdownPort,
        VfsUploadPolicyPort,
    >,
}

struct ActiveUploadWorkerGuard<'a> {
    counter: &'a AtomicUsize,
}

impl ActiveUploadWorkerGuard<'_> {
    fn new(counter: &AtomicUsize) -> ActiveUploadWorkerGuard<'_> {
        counter.fetch_add(1, Ordering::Relaxed);
        ActiveUploadWorkerGuard { counter }
    }
}

impl Drop for ActiveUploadWorkerGuard<'_> {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::Relaxed);
    }
}

impl UploadLifecycleWorker {
    pub(crate) fn new(vfs: Arc<StudioVfs>) -> Self {
        let ledger_batcher = UploadLedgerBatcher::new();
        let processor = UploadProcessor {
            coordinator: VfsCachedStorePort { vfs: vfs.clone() },
            local_payloads: VfsUploadLocalPayloadPort { vfs: vfs.clone() },
            meta: VfsUploadMetaPort { vfs: vfs.clone() },
            remote: VfsRemoteUploadPort {
                vfs: vfs.clone(),
                ledger_batcher,
                ledger_volume_id: Arc::new(AsyncMutex::new(None)),
            },
            shutdown: VfsUploadShutdownPort { vfs: vfs.clone() },
            policy: VfsUploadPolicyPort { vfs: vfs.clone() },
            block_size: vfs.block_size,
            upload_requeue_base: vfs.upload_requeue_base,
            upload_requeue_max: vfs.upload_requeue_max,
        };
        Self { vfs, processor }
    }

    pub(crate) async fn run(self, mut rx: tokio::sync::mpsc::Receiver<()>) {
        debug!("background uploader started");
        let worker_count = self
            .vfs
            .upload_worker_count
            .max(1)
            .min(self.vfs.upload_scheduler.max_concurrency_hint());
        let permits = Arc::new(Semaphore::new(worker_count));
        let scheduling_window = worker_count.saturating_mul(2);
        let mut workers = JoinSet::new();
        debug!(
            upload_worker_count = worker_count,
            upload_max_concurrency_hint = self.vfs.upload_scheduler.max_concurrency_hint(),
            "upload worker pool started"
        );

        let mut ready = ReadyUploads::default();
        let mut delayed = DelayedUploads::default();
        let mut swept_deleted_inode_count = 0;
        #[cfg(test)]
        let mut deletion_sweep_work = DeletionSweepWork::default();
        let mut dispatched_since_yield = 0u32;
        let mut inbound_closed = false;
        loop {
            Self::reap_ready_workers(&mut workers);
            Self::promote_ready_uploads(&mut ready, &mut delayed);
            self.drop_deleted_queued_uploads(
                &mut ready,
                &mut delayed,
                &mut swept_deleted_inode_count,
                #[cfg(test)]
                &mut deletion_sweep_work,
            );

            while !ready.is_empty() {
                Self::reap_ready_workers(&mut workers);
                self.drop_deleted_queued_uploads(
                    &mut ready,
                    &mut delayed,
                    &mut swept_deleted_inode_count,
                    #[cfg(test)]
                    &mut deletion_sweep_work,
                );
                let Some(permit) = permits.clone().try_acquire_owned().ok() else {
                    break;
                };
                // Begin ownership before removing the item from the ready
                // queue so sync-safety cannot miss the queue-to-worker handoff.
                let activity = self.vfs.state.sync_safety_activity.begin_uploading();
                let Some(op) = ready.pop_front() else {
                    drop(activity);
                    drop(permit);
                    break;
                };
                if !self.vfs.cached_store.is_pending_upload_current(&op) {
                    drop(permit);
                    continue;
                }
                if self.queued_upload_deleted_before_dispatch(op.ino) {
                    self.cancel_deleted_queued_upload(op);
                    drop(permit);
                    continue;
                }
                debug!(
                    ino = op.ino,
                    object_id = op.object_id,
                    offset = op.offset,
                    content_epoch = op.content_epoch,
                    retry_count = op.retry_count,
                    not_before_unix_ms = op.not_before_unix_ms,
                    "uploader dispatch op"
                );
                let worker = self.clone();
                workers.spawn(async move {
                    worker.run_single_upload(op, permit, activity).await;
                });
                dispatched_since_yield = dispatched_since_yield.saturating_add(1);
                if dispatched_since_yield >= UPLOAD_WORKER_YIELD_EVERY_OPS {
                    dispatched_since_yield = 0;
                    tokio::task::yield_now().await;
                    Self::reap_ready_workers(&mut workers);
                    Self::promote_ready_uploads(&mut ready, &mut delayed);
                    self.drop_deleted_queued_uploads(
                        &mut ready,
                        &mut delayed,
                        &mut swept_deleted_inode_count,
                        #[cfg(test)]
                        &mut deletion_sweep_work,
                    );
                }
            }

            if self.vfs.uploader_shutdown_requested() {
                break;
            }
            Self::reap_ready_workers(&mut workers);
            if self.fill_pending_upload_window(
                &mut ready,
                &mut delayed,
                workers.len(),
                scheduling_window,
            ) > 0
            {
                // Cancellation-only pages must drain cooperatively without another wakeup.
                if ready.is_empty() {
                    tokio::task::yield_now().await;
                }
                continue;
            }
            let next_pending_deadline = if ready.is_empty()
                && Self::queued_upload_count(&ready, &delayed) + workers.len() < scheduling_window
            {
                self.vfs
                    .cached_store
                    .next_pending_upload_deadline(self.vfs.upload_delay)
            } else {
                None
            };
            if inbound_closed
                && ready.is_empty()
                && delayed.is_empty()
                && workers.is_empty()
                && next_pending_deadline.is_none()
            {
                break;
            }

            let next_delayed_wait = if ready.is_empty() {
                Self::next_delayed_wait(&delayed)
                    .into_iter()
                    .chain(next_pending_deadline.map(|deadline| {
                        Duration::from_millis(deadline.saturating_sub(now_unix_millis()))
                    }))
                    .min()
            } else {
                None
            };
            let sleep_until_ready = async {
                match next_delayed_wait {
                    Some(delay) => tokio::time::sleep(delay).await,
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::pin!(sleep_until_ready);

            tokio::select! {
                biased;
                _ = self.vfs.state.shutdown.uploader_shutdown_token.cancelled() => break,
                Some(join_result) = workers.join_next(), if !workers.is_empty() => {
                    match join_result {
                        Ok(()) => {}
                        Err(error) if error.is_cancelled() => {}
                        Err(error) => warn!(error = %error, "uploader worker join failed"),
                    }
                }
                inbound = rx.recv(), if !inbound_closed => {
                    if inbound.is_none() {
                        inbound_closed = true;
                    }
                }
                _ = self.vfs.state.upload.deleted_uploads_notify.notified() => {}
                _ = &mut sleep_until_ready => {}
            }
        }

        self.drain_workers(&mut workers).await;
    }

    fn enqueue_pending_upload(
        ready: &mut ReadyUploads,
        delayed: &mut DelayedUploads,
        mut op: PendingUpload,
        initial_delay: Duration,
    ) {
        if op.not_before_unix_ms == 0 && !initial_delay.is_zero() {
            op.not_before_unix_ms = op
                .created_unix_ms
                .saturating_add(initial_delay.as_millis().min(u128::from(u64::MAX)) as u64);
        }
        if op.not_before_unix_ms > now_unix_millis() {
            delayed
                .entry(op.not_before_unix_ms)
                .or_default()
                .push_back(op);
        } else {
            ready.push_back(op);
        }
    }

    fn queued_upload_count(ready: &ReadyUploads, delayed: &DelayedUploads) -> usize {
        ready
            .per_inode
            .values()
            .chain(delayed.values())
            .map(VecDeque::len)
            .sum()
    }

    fn fill_pending_upload_window(
        &self,
        ready: &mut ReadyUploads,
        delayed: &mut DelayedUploads,
        active: usize,
        window: usize,
    ) -> usize {
        let capacity = window.saturating_sub(Self::queued_upload_count(ready, delayed) + active);
        if capacity == 0 {
            return 0;
        }
        let page = {
            let deleted_inodes = self.vfs.state.upload.deleted_inodes.lock();
            self.vfs.cached_store.claim_pending_uploads(
                capacity,
                self.vfs.upload_delay,
                &deleted_inodes,
            )
        };
        let claimed = page.len();
        for op in page {
            self.enqueue_or_cancel_deleted_pending_upload(ready, delayed, op);
        }
        claimed
    }

    fn enqueue_or_cancel_deleted_pending_upload(
        &self,
        ready: &mut ReadyUploads,
        delayed: &mut DelayedUploads,
        op: PendingUpload,
    ) {
        if self.queued_upload_deleted_before_dispatch(op.ino) {
            self.cancel_deleted_queued_upload(op);
        } else {
            Self::enqueue_pending_upload(ready, delayed, op, self.vfs.upload_delay);
        }
    }

    fn promote_ready_uploads(ready: &mut ReadyUploads, delayed: &mut DelayedUploads) {
        while let Some((&not_before_unix_ms, _)) = delayed.first_key_value() {
            if not_before_unix_ms > now_unix_millis() {
                break;
            }
            let Some((_, mut ready_ops)) = delayed.pop_first() else {
                break;
            };
            while let Some(op) = ready_ops.pop_front() {
                ready.push_back(op);
            }
        }
    }

    fn remove_deleted_uploads_from_queues(
        ready: &mut ReadyUploads,
        delayed: &mut DelayedUploads,
        deleted_inodes: &HashSet<Ino>,
        #[cfg(test)] work: &mut DeletionSweepWork,
    ) -> Vec<PendingUpload> {
        if deleted_inodes.is_empty() {
            return Vec::new();
        }

        let mut removed = ready.remove_inodes(deleted_inodes);
        let mut empty_delays = Vec::new();
        for (not_before_unix_ms, queue) in delayed.iter_mut() {
            #[cfg(test)]
            {
                work.delayed_ops_inspected += queue.len();
            }
            let mut retained = VecDeque::with_capacity(queue.len());
            while let Some(op) = queue.pop_front() {
                if deleted_inodes.contains(&op.ino) {
                    removed.push(op);
                } else {
                    retained.push_back(op);
                }
            }
            *queue = retained;
            if queue.is_empty() {
                empty_delays.push(*not_before_unix_ms);
            }
        }
        for not_before_unix_ms in empty_delays {
            delayed.remove(&not_before_unix_ms);
        }
        removed
    }

    fn drop_deleted_queued_uploads(
        &self,
        ready: &mut ReadyUploads,
        delayed: &mut DelayedUploads,
        swept_deleted_inode_count: &mut usize,
        #[cfg(test)] work: &mut DeletionSweepWork,
    ) {
        let deleted_inodes = {
            let deleted_inodes = self.vfs.state.upload.deleted_inodes.lock();
            debug_assert!(
                deleted_inodes.len() >= *swept_deleted_inode_count,
                "upload deletion tombstones must only be inserted"
            );
            if deleted_inodes.len() == *swept_deleted_inode_count {
                return;
            }
            // Tombstones are lifetime-protected and only inserted, so their set length is monotonic.
            *swept_deleted_inode_count = deleted_inodes.len();
            #[cfg(test)]
            {
                work.tombstones_copied += deleted_inodes.len();
            }
            deleted_inodes.clone()
        };
        let removed = Self::remove_deleted_uploads_from_queues(
            ready,
            delayed,
            &deleted_inodes,
            #[cfg(test)]
            work,
        );
        for op in removed {
            self.cancel_deleted_queued_upload(op);
        }
    }

    fn queued_upload_deleted_before_dispatch(&self, ino: Ino) -> bool {
        self.vfs.state.upload.deleted_inodes.lock().contains(&ino)
    }

    fn cancel_deleted_queued_upload(&self, op: PendingUpload) {
        self.vfs.cached_store.cancel_upload(&op);
        self.vfs
            .state
            .upload
            .pending_evictions
            .lock()
            .remove(&op.object_id);
        self.vfs
            .state
            .upload
            .upload_canceled_deleted
            .fetch_add(1, Ordering::Relaxed);
        self.vfs
            .debug_pending_inode_state(op.ino, "pending_upload_deleted_before_dispatch");
    }

    fn next_delayed_wait(delayed: &DelayedUploads) -> Option<Duration> {
        delayed.first_key_value().map(|(&not_before_unix_ms, _)| {
            Duration::from_millis(not_before_unix_ms.saturating_sub(now_unix_millis()))
        })
    }

    fn reap_ready_workers(workers: &mut JoinSet<()>) {
        while let Some(join_result) = workers.try_join_next() {
            match join_result {
                Ok(()) => {}
                Err(error) if error.is_cancelled() => {}
                Err(error) => warn!(error = %error, "uploader worker join failed"),
            }
        }
    }

    async fn drain_workers(&self, workers: &mut JoinSet<()>) {
        let join_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if workers.is_empty() {
                break;
            }
            let remaining = join_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                workers.abort_all();
                while workers.join_next().await.is_some() {}
                break;
            }
            match tokio::time::timeout(remaining, workers.join_next()).await {
                Ok(Some(Ok(()))) => {}
                Ok(Some(Err(error))) if error.is_cancelled() => {}
                Ok(Some(Err(error))) => {
                    warn!(error = %error, "uploader worker join failed");
                }
                Ok(None) => break,
                Err(_) => {
                    workers.abort_all();
                    while workers.join_next().await.is_some() {}
                    break;
                }
            }
        }
    }

    async fn run_single_upload(
        &self,
        op: PendingUpload,
        _permit: OwnedSemaphorePermit,
        _activity: super::super::SyncSafetyActivityGuard,
    ) {
        if self.vfs.uploader_shutdown_requested() {
            return;
        }

        self.vfs.state.file_session.note_background_transition(
            op.ino,
            FileSessionOperation::Upload,
            "start",
        );
        debug!(
            ino = op.ino,
            object_id = op.object_id,
            offset = op.offset,
            content_epoch = op.content_epoch,
            retry_count = op.retry_count,
            not_before_unix_ms = op.not_before_unix_ms,
            "process_upload start"
        );

        let _active_worker =
            ActiveUploadWorkerGuard::new(&self.vfs.state.upload.active_upload_workers);
        let outcome = self.processor.process_upload(op.clone()).await;
        if outcome == UploadOutcome::Completed {
            self.vfs.state.file_session.note_background_transition(
                op.ino,
                FileSessionOperation::Upload,
                "complete",
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex;
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use studiofs_data::DataStoreConfig;
    use studiofs_meta::schema::{CURRENT_FORMAT_VERSION, FormatInfo, MetadataConfig, UploadState};
    use studiofs_meta::{MetaEngine, MetaFormat, MetaInodes, MetaPayloadObjects, RedbMetaEngine};
    use tempfile::TempDir;
    use tokio::runtime::Runtime;
    use tokio::sync::oneshot;

    type FakePendingInodes = Arc<Mutex<HashSet<Ino>>>;
    type FakeProcessor = UploadProcessor<
        FakeCoordinator,
        FakeLocalPayloads,
        FakeMeta,
        FakeRemote,
        FakeShutdown,
        FakePolicy,
    >;

    #[derive(Clone)]
    struct GatedVfsUploadLocalPayloadPort {
        inner: VfsUploadLocalPayloadPort,
        read_entered: Arc<tokio::sync::Notify>,
        release_read: Arc<tokio::sync::Notify>,
    }

    impl UploadLocalPayloadPort for GatedVfsUploadLocalPayloadPort {
        fn mark_uploading(&self, object_id: u64) -> VfsResult<Option<u64>> {
            self.inner.mark_uploading(object_id)
        }

        fn mark_upload_failed(&self, object_id: u64) -> VfsResult<()> {
            self.inner.mark_upload_failed(object_id)
        }

        async fn prepare_local_priority_read(&self, object_id: u64) -> VfsResult<()> {
            self.inner.prepare_local_priority_read(object_id).await
        }

        async fn read_for_upload(
            &self,
            object_id: u64,
            payload_len: u64,
        ) -> VfsResult<Option<UploadPayload>> {
            self.read_entered.notify_one();
            self.release_read.notified().await;
            self.inner.read_for_upload(object_id, payload_len).await
        }

        async fn remove(&self, object_id: u64) -> VfsResult<()> {
            self.inner.remove(object_id).await
        }

        async fn mark_uploaded(
            &self,
            object_id: u64,
            checksum: Option<(u64, UploadPayload, u64)>,
        ) -> VfsResult<()> {
            self.inner.mark_uploaded(object_id, checksum).await
        }

        async fn remove_upload_hot(&self, object_id: u64) -> VfsResult<()> {
            self.inner.remove_upload_hot(object_id).await
        }

        async fn remove_upload_stage(&self, object_id: u64) -> VfsResult<()> {
            self.inner.remove_upload_stage(object_id).await
        }

        fn open_handle_count(&self, ino: Ino) -> usize {
            self.inner.open_handle_count(ino)
        }

        fn record_deferred_deleted_local_payload(&self, ino: Ino, object_id: u64) {
            self.inner
                .record_deferred_deleted_local_payload(ino, object_id);
        }

        fn clear_pending_eviction(&self, object_id: u64) -> bool {
            self.inner.clear_pending_eviction(object_id)
        }
    }

    #[test]
    fn active_upload_worker_guard_decrements_on_drop() {
        let active_workers = AtomicUsize::new(0);
        {
            let _guard = ActiveUploadWorkerGuard::new(&active_workers);
            assert_eq!(active_workers.load(Ordering::Relaxed), 1);
        }
        assert_eq!(active_workers.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn sfs1207_cancelled_ledger_leader_releases_followers_and_allows_restart() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "ledger-cancel");
        rt.block_on(async {
            let batcher = UploadLedgerBatcher::new();
            let submit = || {
                batcher.begin(
                    vfs.meta.clone(),
                    vec![UploadedFragmentLedgerEntry {
                        volume_id: 7,
                        object_id: 11,
                        fragment_index: 0,
                        object_key: "objects/11".to_owned(),
                        expected_byte_length: 1,
                        expected_sha256: [0; 32],
                    }],
                )
            };
            let mut leader = Box::pin(submit());
            let mut follower = Box::pin(submit());
            assert!(futures::poll!(&mut leader).is_pending());
            assert!(futures::poll!(&mut follower).is_pending());
            drop(leader);
            let error = tokio::time::timeout(Duration::from_secs(2), follower)
                .await
                .expect("follower stranded")
                .unwrap_err();
            assert!(error.to_string().contains("batcher stopped"));
            tokio::time::timeout(Duration::from_secs(2), submit())
                .await
                .expect("successor stranded")
                .expect("restart ledger");
        });
    }

    #[test]
    fn upload_ledger_batches_entries_from_multiple_objects() {
        let mut inner = UploadLedgerBatchInner::default();
        let (first_result, _first_result_receiver) = oneshot::channel();
        let (second_result, _second_result_receiver) = oneshot::channel();
        inner.queue.push_back(UploadLedgerBatchRequest {
            entries: vec![UploadedFragmentLedgerEntry {
                volume_id: 7,
                object_id: 11,
                fragment_index: 0,
                object_key: "objects/11".to_owned(),
                expected_byte_length: 1,
                expected_sha256: [0; 32],
            }],
            result: first_result,
        });
        inner.queue.push_back(UploadLedgerBatchRequest {
            entries: vec![UploadedFragmentLedgerEntry {
                volume_id: 7,
                object_id: 12,
                fragment_index: 0,
                object_key: "objects/12".to_owned(),
                expected_byte_length: 1,
                expected_sha256: [0; 32],
            }],
            result: second_result,
        });

        let requests = take_upload_ledger_batch(&mut inner);
        let object_ids = requests
            .into_iter()
            .flat_map(|request| request.entries)
            .map(|entry| entry.object_id)
            .collect::<Vec<_>>();

        assert_eq!(object_ids, vec![11, 12]);
    }

    #[test]
    fn sliced_fragments_need_no_shared_metadata() {
        let fragments = VfsRemoteUploadPort::slice_fragments(Bytes::from_static(b"local-upload"));

        assert_eq!(fragments.len(), CLOUD_FRAGMENT_COUNT);
        assert_eq!(fragments[0], Bytes::from_static(b"local-upload"));
    }

    #[tokio::test]
    async fn prepared_fragments_ledger_matches_materialized_bytes_across_chunk_boundaries() {
        use opendal::{Operator, services::Memory};
        use sha2::{Digest, Sha256};
        use studiofs_data::store::{DataStore, DataStoreConfig, DataStoreCryptoConfig};
        use studiofs_meta::EncryptionConfig;
        use studiofs_meta::trash::CompressionPolicy;

        let config = DataStoreConfig {
            endpoint: "memory://".into(),
            bucket: "unit-test".into(),
            access_key: "access".into(),
            secret_key: "secret".into(),
            rotating_credentials: None,
            region: "us-east-1".into(),
            volume_name: "unit-volume".into(),
            data_prefix: "unit-volume/objects/".into(),
            volume_uuid: "worker-ledger-test-volume".into(),
            crypto: DataStoreCryptoConfig::from(EncryptionConfig::new([0x44; 32])),
        };
        let raw_op = Operator::new(Memory::default()).unwrap();
        let store = DataStore::with_operator_for_test(&config, raw_op).unwrap();

        for policy in [CompressionPolicy::off(), CompressionPolicy::zstd_default()] {
            for size in [0, 1024 * 1024 + 128, CLOUD_FRAGMENT_SIZE] {
                let raw = Bytes::from((0..size).map(|i| (i % 13) as u8).collect::<Vec<_>>());
                for (idx, fragment) in VfsRemoteUploadPort::slice_fragments(raw)
                    .into_iter()
                    .enumerate()
                {
                    let key = format!("unit-volume/objects/0001/{policy}/{size}/{idx}");
                    let prepared = store
                        .prepare_payload_with_policy(&key, fragment.clone(), policy)
                        .await
                        .expect("prepare fragment");
                    store
                        .put_prepared_by_key(&key, prepared.clone())
                        .await
                        .expect("put prepared fragment");
                    let (remote_stfs, _) = store
                        .get_payload_by_key_with_stats(&key)
                        .await
                        .expect("read back remote stfs");
                    let bytes = remote_stfs.to_bytes();
                    assert_eq!(prepared.plaintext_len(), bytes.len());
                    let (decoded, verified_checksum) =
                        studiofs_data::compression::decode_object_with_checksum(bytes.clone())
                            .await
                            .expect("decode remote stfs");
                    assert_eq!(decoded, fragment);
                    assert_eq!(prepared.payload_xxh64(), verified_checksum);
                    assert_eq!(
                        prepared.stfs_sha256(),
                        <[u8; 32]>::from(Sha256::digest(&bytes))
                    );
                }
            }
        }
    }

    #[test]
    fn upload_completion_drain_guard_resets_draining_on_drop() {
        let draining = AtomicBool::new(true);
        {
            let _guard = UploadCompletionDrainGuard {
                draining: &draining,
                armed: true,
            };
        }

        assert!(!draining.load(Ordering::Acquire));
    }

    #[test]
    fn upload_completion_drain_guard_disarm_preserves_draining_flag() {
        let draining = AtomicBool::new(true);
        {
            let mut guard = UploadCompletionDrainGuard {
                draining: &draining,
                armed: true,
            };
            guard.disarm();
        }

        assert!(draining.load(Ordering::Acquire));
    }

    #[test]
    fn reattach_uploaded_object_marks_full_block_at_nonzero_object_offset_as_full() {
        let block_size = 4096;
        let object_id = 42;
        let spans = vec![ResolvedSliceSpan {
            chunk_id: ChunkId(0),
            range: SliceRange::new(block_size, block_size * 2).expect("hole range"),
            source: ResolvedSliceSource::Hole,
            slice_id: None,
            slice_order: None,
            payload: None,
        }];

        let reattached = uploaded_object_reattach_slices(
            &spans,
            object_id,
            ObjectFileMapping::whole(0, u64::from(block_size * 2)),
            block_size,
        )
        .expect("full block should reattach over a hole");
        let payload = reattached[0].1[0]
            .payload
            .as_ref()
            .expect("reattached slice should carry payload");

        assert_eq!(payload.object_id, object_id);
        assert_eq!(payload.offset, block_size);
        assert_eq!(payload.length, block_size);
        assert!(
            !payload.is_partial(),
            "logical full blocks remain full even when their object offset is non-zero"
        );
    }

    #[derive(Clone, Default)]
    struct FakeUploadTrace {
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl FakeUploadTrace {
        fn record(&self, event: &'static str) {
            self.events.lock().push(event);
        }
    }

    #[derive(Clone, Default)]
    struct FakeCoordinator {
        trace: FakeUploadTrace,
        completed: Arc<Mutex<Vec<u64>>>,
        cancelled: Arc<Mutex<Vec<u64>>>,
        requeued: Arc<Mutex<Vec<PendingUpload>>>,
        submitted: Arc<Mutex<Vec<PendingUpload>>>,
        pending_inodes: FakePendingInodes,
        reject_rebased_requeue: Arc<AtomicBool>,
    }

    impl CachedStorePort for FakeCoordinator {
        fn complete_upload(&self, op: &PendingUpload) {
            self.trace.record("queue_completion");
            self.completed.lock().push(op.object_id);
            self.pending_inodes.lock().remove(&op.ino);
        }

        fn requeue_upload(&self, op: PendingUpload) -> bool {
            self.requeued.lock().push(op);
            true
        }

        fn submit_upload(&self, op: &PendingUpload) {
            self.submitted.lock().push(op.clone());
        }

        fn requeue_rebased_upload(&self, _current: &PendingUpload, rebased: PendingUpload) -> bool {
            if self.reject_rebased_requeue.load(Ordering::Relaxed) {
                return false;
            }
            self.requeued.lock().push(rebased);
            true
        }

        fn cancel_upload(&self, op: &PendingUpload) {
            self.cancelled.lock().push(op.object_id);
            self.pending_inodes.lock().remove(&op.ino);
        }
    }

    #[derive(Clone, Default)]
    struct FakeLocalPayloads {
        trace: FakeUploadTrace,
        upload_reads: Arc<Mutex<HashMap<u64, Option<Bytes>>>>,
        fail_read_for_upload: Arc<AtomicBool>,
        cancel_token_during_read: Arc<Mutex<Option<CancellationToken>>>,
        removed: Arc<Mutex<Vec<u64>>>,
        upload_hot_removed: Arc<Mutex<Vec<u64>>>,
        upload_stage_removed: Arc<Mutex<Vec<u64>>>,
        uploaded: Arc<Mutex<Vec<u64>>>,
        fail_mark_uploaded: Arc<AtomicBool>,
        fail_mark_upload_failed: Arc<AtomicBool>,
        fail_remove: Arc<AtomicBool>,
        failed: Arc<Mutex<Vec<u64>>>,
        deferred: Arc<Mutex<Vec<(Ino, u64)>>>,
        pending_evictions: Arc<Mutex<HashSet<u64>>>,
        open_handles: Arc<Mutex<HashMap<Ino, usize>>>,
    }

    impl UploadLocalPayloadPort for FakeLocalPayloads {
        fn mark_uploading(&self, _object_id: u64) -> VfsResult<Option<u64>> {
            Ok(None)
        }

        fn mark_upload_failed(&self, object_id: u64) -> VfsResult<()> {
            self.failed.lock().push(object_id);
            if self.fail_mark_upload_failed.swap(false, Ordering::Relaxed) {
                return Err(VfsError::Other(
                    "injected mark_upload_failed failure".into(),
                ));
            }
            Ok(())
        }

        async fn prepare_local_priority_read(&self, _object_id: u64) -> VfsResult<()> {
            Ok(())
        }

        async fn read_for_upload(
            &self,
            object_id: u64,
            _payload_len: u64,
        ) -> VfsResult<Option<UploadPayload>> {
            if let Some(token) = self.cancel_token_during_read.lock().take() {
                token.cancel();
            }
            if self.fail_read_for_upload.swap(false, Ordering::Relaxed) {
                return Err(VfsError::Other(
                    "injected upload payload read failure".into(),
                ));
            }
            Ok(self
                .upload_reads
                .lock()
                .get(&object_id)
                .cloned()
                .unwrap_or_else(|| Some(Bytes::from_static(b"payload")))
                .map(|bytes| UploadPayload {
                    bytes,
                    from_indexed_file: true,
                }))
        }

        async fn remove(&self, object_id: u64) -> VfsResult<()> {
            self.removed.lock().push(object_id);
            if self.fail_remove.load(Ordering::Relaxed) {
                return Err(VfsError::Other("injected payload removal failure".into()));
            }
            Ok(())
        }

        async fn mark_uploaded(
            &self,
            object_id: u64,
            _checksum: Option<(u64, UploadPayload, u64)>,
        ) -> VfsResult<()> {
            self.trace.record("local_cleanup");
            self.uploaded.lock().push(object_id);
            if self.fail_mark_uploaded.swap(false, Ordering::Relaxed) {
                return Err(VfsError::Other("injected mark_uploaded failure".into()));
            }
            Ok(())
        }

        async fn remove_upload_hot(&self, object_id: u64) -> VfsResult<()> {
            self.upload_hot_removed.lock().push(object_id);
            Ok(())
        }

        async fn remove_upload_stage(&self, object_id: u64) -> VfsResult<()> {
            self.upload_stage_removed.lock().push(object_id);
            Ok(())
        }

        fn open_handle_count(&self, ino: Ino) -> usize {
            self.open_handles.lock().get(&ino).copied().unwrap_or(0)
        }

        fn record_deferred_deleted_local_payload(&self, ino: Ino, object_id: u64) {
            self.deferred.lock().push((ino, object_id));
        }

        fn clear_pending_eviction(&self, object_id: u64) -> bool {
            self.pending_evictions.lock().remove(&object_id)
        }
    }

    type UploadedOverlayObjectRecord = (Ino, u64, u64);
    type ReattachedUploadRecord = (Ino, u64, u64, ObjectFileMapping, u32);

    #[derive(Clone)]
    struct FakeMeta {
        trace: FakeUploadTrace,
        attrs: Arc<Mutex<HashMap<Ino, Option<InodeAttr>>>>,
        overlay_objects: Arc<Mutex<HashMap<Ino, HashSet<u64>>>>,
        presence_checks: Arc<AtomicUsize>,
        pending_deletions: Arc<Mutex<Vec<u64>>>,
        uploaded_overlay_objects: Arc<Mutex<Vec<UploadedOverlayObjectRecord>>>,
        reattached_uploads: Arc<Mutex<Vec<ReattachedUploadRecord>>>,
        reattach_epoch: Arc<Mutex<Option<u64>>>,
        reattach_epoch_sequence: Arc<Mutex<Vec<Option<u64>>>>,
        attr_error: Arc<Mutex<Option<VfsError>>>,
        advance_epoch_after_get_attr: Arc<AtomicBool>,
        restore_overlay_on_gate: Arc<Mutex<Option<(Ino, u64)>>>,
    }

    impl Default for FakeMeta {
        fn default() -> Self {
            Self {
                trace: FakeUploadTrace::default(),
                attrs: Arc::new(Mutex::new(HashMap::new())),
                overlay_objects: Arc::new(Mutex::new(HashMap::new())),
                presence_checks: Arc::new(AtomicUsize::new(0)),
                pending_deletions: Arc::new(Mutex::new(Vec::new())),
                uploaded_overlay_objects: Arc::new(Mutex::new(Vec::new())),
                reattached_uploads: Arc::new(Mutex::new(Vec::new())),
                reattach_epoch: Arc::new(Mutex::new(None)),
                reattach_epoch_sequence: Arc::new(Mutex::new(Vec::new())),
                attr_error: Arc::default(),
                advance_epoch_after_get_attr: Arc::new(AtomicBool::new(false)),
                restore_overlay_on_gate: Arc::new(Mutex::new(None)),
            }
        }
    }

    impl UploadMetaPort for FakeMeta {
        async fn get_attr(&self, ino: Ino) -> VfsResult<Option<InodeAttr>> {
            if let Some(error) = self.attr_error.lock().take() {
                return upload_inode_attr(Err(error));
            }
            let mut attrs = self.attrs.lock();
            let attr = attrs.get(&ino).cloned().flatten();
            // Models a local size change committing right after this read.
            if self.advance_epoch_after_get_attr.load(Ordering::Relaxed)
                && let Some(Some(current)) = attrs.get_mut(&ino)
            {
                current.content_epoch += 1;
            }
            Ok(attr)
        }

        async fn has_regular_file_overlay_object_if_matches(
            &self,
            ino: Ino,
            expected_epoch: u64,
            object_id: u64,
        ) -> VfsResult<bool> {
            self.presence_checks.fetch_add(1, Ordering::Relaxed);
            let epoch_matches = self
                .attrs
                .lock()
                .get(&ino)
                .and_then(|attr| attr.as_ref())
                .map(|attr| attr.content_epoch == expected_epoch)
                .unwrap_or(false);
            if !epoch_matches {
                return Ok(false);
            }
            Ok(self
                .overlay_objects
                .lock()
                .get(&ino)
                .is_some_and(|objects| objects.contains(&object_id)))
        }

        type InodeUploadGate = ();

        async fn enter_inode_upload_gate(&self, _ino: Ino) -> Self::InodeUploadGate {
            // Models a truncate rollback that finishes before the gate is granted.
            if let Some((ino, object_id)) = self.restore_overlay_on_gate.lock().take() {
                self.overlay_objects
                    .lock()
                    .entry(ino)
                    .or_default()
                    .insert(object_id);
            }
        }

        async fn has_regular_file_overlay_object(
            &self,
            ino: Ino,
            object_id: u64,
        ) -> VfsResult<bool> {
            self.presence_checks.fetch_add(1, Ordering::Relaxed);
            Ok(self
                .overlay_objects
                .lock()
                .get(&ino)
                .is_some_and(|objects| objects.contains(&object_id)))
        }

        async fn mark_regular_file_overlay_object_uploaded_if_matches(
            &self,
            ino: Ino,
            expected_epoch: u64,
            object_id: u64,
        ) -> VfsResult<bool> {
            let matches = self
                .attrs
                .lock()
                .get(&ino)
                .and_then(|attr| attr.as_ref())
                .map(|attr| attr.content_epoch == expected_epoch)
                .unwrap_or(false)
                && self
                    .overlay_objects
                    .lock()
                    .get(&ino)
                    .is_some_and(|objects| objects.contains(&object_id));
            if matches {
                self.trace.record("local_metadata");
                self.uploaded_overlay_objects
                    .lock()
                    .push((ino, expected_epoch, object_id));
            }
            Ok(matches)
        }

        async fn reattach_uploaded_object_if_uncovered(
            &self,
            ino: Ino,
            content_epoch: u64,
            object_id: u64,
            mapping: ObjectFileMapping,
            block_size: u32,
        ) -> VfsResult<Option<u64>> {
            self.reattached_uploads.lock().push((
                ino,
                content_epoch,
                object_id,
                mapping,
                block_size,
            ));
            if mapping.len == 0 {
                return Ok(None);
            }
            let mut sequence = self.reattach_epoch_sequence.lock();
            if !sequence.is_empty() {
                return Ok(sequence.remove(0));
            }
            Ok(*self.reattach_epoch.lock())
        }

        async fn add_pending_deletion(&self, object_id: u64, _timestamp: i64) -> VfsResult<()> {
            self.pending_deletions.lock().push(object_id);
            Ok(())
        }
    }

    #[derive(Clone)]
    struct FakeRemote {
        trace: FakeUploadTrace,
        adaptive_penalty_ms: u64,
        visibility: Arc<Mutex<RemoteVisibility>>,
        visibility_checks: Arc<AtomicUsize>,
        visibility_after_upload: Arc<Mutex<Option<RemoteVisibility>>>,
        upload_result: Arc<Mutex<Option<UploadPutOutcome>>>,
        remove_overlay_after_upload: Arc<Mutex<Option<(FakeMeta, Ino, u64)>>>,
        remove_overlay_after_visibility: Arc<Mutex<Option<(FakeMeta, Ino, u64)>>>,
        advance_epoch_after_upload: Arc<Mutex<Option<(FakeMeta, Ino, u64)>>>,
        mark_deleted_after_upload: Arc<Mutex<Option<(FakeShutdown, Ino)>>>,
        cancel_token_after_upload: Arc<AtomicBool>,
    }

    impl Default for FakeRemote {
        fn default() -> Self {
            Self {
                trace: FakeUploadTrace::default(),
                adaptive_penalty_ms: 0,
                visibility: Arc::new(Mutex::new(RemoteVisibility::NotVisible)),
                visibility_checks: Arc::new(AtomicUsize::new(0)),
                visibility_after_upload: Arc::new(Mutex::new(Some(RemoteVisibility::Visible))),
                upload_result: Arc::new(Mutex::new(Some(UploadPutOutcome::Uploaded(None)))),
                remove_overlay_after_upload: Arc::new(Mutex::new(None)),
                remove_overlay_after_visibility: Arc::new(Mutex::new(None)),
                advance_epoch_after_upload: Arc::new(Mutex::new(None)),
                mark_deleted_after_upload: Arc::new(Mutex::new(None)),
                cancel_token_after_upload: Arc::new(AtomicBool::new(false)),
            }
        }
    }

    impl RemoteUploadPort for FakeRemote {
        fn adaptive_penalty_ms(&self) -> u64 {
            self.adaptive_penalty_ms
        }

        fn upload_admission_delay(&self, adaptive_penalty: Duration) -> Duration {
            adaptive_penalty
        }

        fn fragment_keys(&self, object_id: u64) -> Vec<String> {
            vec![format!("objects/{object_id}")]
        }

        async fn all_fragments_visible(
            &self,
            _op: &PendingUpload,
            _fragment_keys: &[String],
            _cancel_token: &CancellationToken,
        ) -> RemoteVisibility {
            self.visibility_checks.fetch_add(1, Ordering::Relaxed);
            let visibility = *self.visibility.lock();
            if matches!(visibility, RemoteVisibility::Visible)
                && let Some((meta, ino, object_id)) =
                    self.remove_overlay_after_visibility.lock().take()
                && let Some(objects) = meta.overlay_objects.lock().get_mut(&ino)
            {
                objects.remove(&object_id);
            }
            visibility
        }

        async fn upload_fragments(
            &self,
            _op: &PendingUpload,
            _block_index: u32,
            _raw_payload: Bytes,
            _fragment_keys: &[String],
            cancel_token: &CancellationToken,
        ) -> UploadPutOutcome {
            self.trace.record("remote_put");
            if cancel_token.is_cancelled() {
                return UploadPutOutcome::Cancelled;
            }
            let outcome = self
                .upload_result
                .lock()
                .take()
                .unwrap_or(UploadPutOutcome::Uploaded(None));
            if matches!(outcome, UploadPutOutcome::Uploaded(_))
                && let Some(visibility) = self.visibility_after_upload.lock().take()
            {
                *self.visibility.lock() = visibility;
            }
            if matches!(outcome, UploadPutOutcome::Uploaded(_))
                && self
                    .cancel_token_after_upload
                    .swap(false, Ordering::Relaxed)
            {
                cancel_token.cancel();
            }
            if matches!(outcome, UploadPutOutcome::Uploaded(_))
                && let Some((meta, ino, object_id)) = self.remove_overlay_after_upload.lock().take()
                && let Some(objects) = meta.overlay_objects.lock().get_mut(&ino)
            {
                objects.remove(&object_id);
            }
            if matches!(outcome, UploadPutOutcome::Uploaded(_))
                && let Some((meta, ino, content_epoch)) =
                    self.advance_epoch_after_upload.lock().take()
                && let Some(Some(attr)) = meta.attrs.lock().get_mut(&ino)
            {
                attr.content_epoch = content_epoch;
            }
            if matches!(outcome, UploadPutOutcome::Uploaded(_))
                && let Some((shutdown, ino)) = self.mark_deleted_after_upload.lock().take()
            {
                shutdown.deleted_inodes.lock().insert(ino);
            }
            outcome
        }
    }

    #[derive(Clone)]
    struct FakeShutdown {
        trace: FakeUploadTrace,
        shutdown_requested: Arc<AtomicBool>,
        deleted_inodes: Arc<Mutex<HashSet<Ino>>>,
        pending_inodes: FakePendingInodes,
        cleared_deleted: Arc<Mutex<Vec<Ino>>>,
        released_tokens: Arc<Mutex<Vec<Ino>>>,
        canceled_deleted: Arc<AtomicU64>,
        canceled_stale: Arc<AtomicU64>,
        canceled_stale_after_put: Arc<AtomicU64>,
        canceled_stale_after_put_bytes: Arc<AtomicU64>,
        requeues: Arc<AtomicU64>,
        shutdown_token: CancellationToken,
        upload_cancel_token: CancellationToken,
    }

    impl Default for FakeShutdown {
        fn default() -> Self {
            Self {
                trace: FakeUploadTrace::default(),
                shutdown_requested: Arc::new(AtomicBool::new(false)),
                deleted_inodes: Arc::new(Mutex::new(HashSet::new())),
                pending_inodes: Arc::new(Mutex::new(HashSet::new())),
                cleared_deleted: Arc::new(Mutex::new(Vec::new())),
                released_tokens: Arc::new(Mutex::new(Vec::new())),
                canceled_deleted: Arc::new(AtomicU64::new(0)),
                canceled_stale: Arc::new(AtomicU64::new(0)),
                canceled_stale_after_put: Arc::new(AtomicU64::new(0)),
                canceled_stale_after_put_bytes: Arc::new(AtomicU64::new(0)),
                requeues: Arc::new(AtomicU64::new(0)),
                shutdown_token: CancellationToken::new(),
                upload_cancel_token: CancellationToken::new(),
            }
        }
    }

    impl UploadShutdownPort for FakeShutdown {
        fn uploader_shutdown_requested(&self) -> bool {
            self.shutdown_requested.load(Ordering::Relaxed)
        }

        fn shutdown_token(&self) -> CancellationToken {
            self.shutdown_token.clone()
        }

        fn uploader_cancel_token_for_inode(&self, _ino: Ino) -> CancellationToken {
            self.upload_cancel_token.clone()
        }

        fn maybe_release_upload_cancel_token(&self, ino: Ino) {
            if !self.pending_inodes.lock().contains(&ino) {
                self.trace.record("unpin");
                self.released_tokens.lock().push(ino);
            }
        }

        fn deleted_inode_marked(&self, ino: Ino) -> bool {
            self.deleted_inodes.lock().contains(&ino)
        }

        fn maybe_clear_deleted_inode_marker(&self, ino: Ino) {
            self.cleared_deleted.lock().push(ino);
            self.deleted_inodes.lock().remove(&ino);
        }

        fn record_canceled_deleted(&self) {
            self.canceled_deleted.fetch_add(1, Ordering::Relaxed);
        }

        fn record_canceled_stale(&self) {
            self.canceled_stale.fetch_add(1, Ordering::Relaxed);
        }

        fn record_canceled_stale_after_put(&self, bytes_uploaded: u64) {
            self.canceled_stale.fetch_add(1, Ordering::Relaxed);
            self.canceled_stale_after_put
                .fetch_add(1, Ordering::Relaxed);
            self.canceled_stale_after_put_bytes
                .fetch_add(bytes_uploaded, Ordering::Relaxed);
        }

        fn record_requeue(&self) {
            self.requeues.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[derive(Clone, Default)]
    struct FakePolicy {
        trace: FakeUploadTrace,
        sticky_errors: Arc<Mutex<Vec<(Ino, String)>>>,
        quarantines: Arc<Mutex<Vec<(Ino, u64, String)>>>,
        refreshed: Arc<Mutex<Vec<Ino>>>,
        finalized_upload_epochs: Arc<Mutex<Vec<(Ino, u64)>>>,
        live_extent_epochs: Arc<Mutex<HashMap<(Ino, u64), u64>>>,
        invalid_graph: Arc<AtomicBool>,
    }

    impl UploadPolicyPort for FakePolicy {
        fn is_invalid_regular_file_graph_error(&self, _error: &VfsError) -> bool {
            self.invalid_graph.load(Ordering::Relaxed)
        }

        async fn invalid_regular_file_graph_attr_size(&self, _ino: Ino) -> u64 {
            0
        }

        fn quarantine_invalid_regular_file_graph(&self, ino: Ino, size: u64, error: &VfsError) {
            self.quarantines.lock().push((ino, size, error.to_string()));
        }

        fn mark_upload_sticky_error(&self, ino: Ino, error: &VfsError) {
            self.sticky_errors.lock().push((ino, error.to_string()));
        }

        fn clear_upload_sticky_error(&self, _ino: Ino) {}

        fn debug_pending_inode_state(&self, _ino: Ino, _event: &'static str) {}

        fn live_extent_epoch_for_object(&self, ino: Ino, object_id: u64) -> Option<u64> {
            self.live_extent_epochs
                .lock()
                .get(&(ino, object_id))
                .copied()
        }

        async fn refresh_incarnation_state(&self, ino: Ino) {
            self.trace.record("refresh_incarnation");
            self.refreshed.lock().push(ino);
        }

        async fn finalize_completed_upload_epoch(&self, ino: Ino, content_epoch: u64) {
            self.trace.record("epoch_finalization");
            self.finalized_upload_epochs
                .lock()
                .push((ino, content_epoch));
        }
    }

    fn make_attr(ino: Ino, content_epoch: u64) -> InodeAttr {
        let mut attr = InodeAttr::new_file(ino, 1, 0, 0, 0o644);
        attr.content_epoch = content_epoch;
        attr
    }

    fn test_format_info(volume_suffix: &str) -> FormatInfo {
        let volume_name = format!("upload-worker-{volume_suffix}-{}", std::process::id());
        FormatInfo {
            format_version: CURRENT_FORMAT_VERSION,
            name: volume_name.clone(),
            uuid: format!("upload-worker-uuid-{volume_suffix}"),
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

    fn make_unstarted_test_vfs(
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
            crate::VfsConfig::default()
                .try_into()
                .expect("default VFS config should validate"),
        )
        .expect("create vfs");
        (rt, vfs, meta)
    }

    #[test]
    fn upload_disk_reread_falls_back_without_stage_link_after_foreground_idle() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "upload-yields-to-read");
        let object_id = 0xA1A0_0001;
        let payload = Bytes::from_static(b"disk-backed upload payload");

        rt.block_on(async {
            vfs.payload_store_put_async(object_id, payload.clone(), false)
                .await
                .expect("persist upload payload");
            assert!(
                !vfs.upload_stage_contains_async(object_id)
                    .await
                    .expect("check upload stage"),
                "payload should have no upload-stage hardlink"
            );
            vfs.state.read.mark_foreground_read(now_unix_millis());

            let port = VfsUploadLocalPayloadPort { vfs: vfs.clone() };
            let reread =
                tokio::spawn(
                    async move { port.read_for_upload(object_id, payload.len() as u64).await },
                );

            tokio::time::sleep(Duration::from_millis(25)).await;
            assert!(
                !reread.is_finished(),
                "background disk reread must not compete with an active foreground read"
            );

            vfs.state.read.unmark_foreground_read(now_unix_millis());
            let reread_payload = tokio::time::timeout(Duration::from_secs(2), reread)
                .await
                .expect("upload reread should resume after foreground idle grace")
                .expect("upload reread task")
                .expect("upload reread result")
                .expect("persisted payload should exist");
            assert_eq!(
                reread_payload.bytes,
                Bytes::from_static(b"disk-backed upload payload")
            );
            assert_eq!(
                vfs.state
                    .upload
                    .upload_fallback_rereads
                    .load(Ordering::Relaxed),
                1,
                "missing stage link should use the local payload backend fallback"
            );
            assert_eq!(
                vfs.state
                    .upload
                    .upload_staged_payload_reads
                    .load(Ordering::Relaxed),
                0
            );
        });
    }

    #[test]
    fn vfs_upload_meta_get_attr_distinguishes_missing_inode_from_executor_failure() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "upload-attr-error");
        let port = VfsUploadMetaPort { vfs };
        let ino = make_pending_upload().ino;

        assert!(matches!(rt.block_on(port.get_attr(ino)), Ok(None)));

        // A stopped runtime rejects the real metadata executor's blocking task.
        let handle = rt.handle().clone();
        drop(rt);
        let result = handle.block_on(port.get_attr(ino));
        assert!(matches!(result, Err(VfsError::Join(error)) if error.is_cancelled()));
    }

    #[test]
    fn vfs_upload_meta_reattaches_newer_stale_upload_when_latest_range_is_hole() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "reattach-newer-stale-upload");
        let created = vfs
            .create(1, b"reattach-newer-stale-upload.bin", 0, 0, 0o644)
            .expect("create sparse file");
        let mut ready_attr = created;
        ready_attr.size = 2_097_275;
        ready_attr.committed_size = ready_attr.size;
        ready_attr.content_epoch = 2;
        ready_attr.committed_content_epoch = 2;
        ready_attr.upload_state = UploadState::Ready;
        meta.set_attr(&ready_attr)
            .expect("seed published sparse attr");

        let port = VfsUploadMetaPort { vfs: vfs.clone() };
        let rebased_epoch = rt
            .block_on(port.reattach_uploaded_object_if_uncovered(
                ready_attr.ino,
                3,
                6,
                ObjectFileMapping::whole(1_048_569, 262),
                vfs.block_size,
            ))
            .expect("reattach uploaded payload");

        assert_eq!(
            rebased_epoch,
            Some(3),
            "a newer queued upload should be restored at its queued epoch when the latest graph still has a hole"
        );
        let attr = meta.get_attr(ready_attr.ino).expect("load rebased attr");
        assert_eq!(attr.content_epoch, 3);
        assert_eq!(attr.committed_content_epoch, 2);
        assert_eq!(attr.size, ready_attr.size);
        assert!(
            meta.has_regular_file_overlay_object_if_matches(ready_attr.ino, 3, 6)
                .expect("rebased overlay object present"),
            "rebased upload must become the current overlay object"
        );
    }

    #[test]
    fn vfs_upload_meta_reattaches_materialized_sparse_upload_over_uncovered_tail() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "reattach-materialized-sparse-upload");
        let created = vfs
            .create(1, b"reattach-materialized-sparse-upload.bin", 0, 0, 0o644)
            .expect("create sparse file");
        let prefix_len = 233u32;
        let materialized_len = 1_048_831u64;
        let published_prefix_object = 4;
        let materialized_upload_object = 6;

        let mut published_attr = created;
        published_attr.size = u64::from(prefix_len);
        published_attr.content_epoch = 1;
        published_attr.upload_state = UploadState::Updating;
        meta.set_attr(&published_attr)
            .expect("seed prefix attr before publish");
        let prefix_slice = SliceRecord::new(
            SliceId(0),
            SliceOrder(0),
            SliceRange::new(0, prefix_len).expect("prefix range"),
            PayloadRef::new_partial(published_prefix_object, prefix_len),
        );
        meta.flush_regular_file_overlay_slices_with_attr(
            published_attr.ino,
            &[(ChunkId(0), vec![prefix_slice])],
            Some(&published_attr),
        )
        .expect("stage published prefix object");
        assert!(
            meta.mark_regular_file_overlay_object_uploaded_if_matches(
                published_attr.ino,
                1,
                published_prefix_object,
            )
            .expect("mark prefix uploaded")
        );
        assert!(
            meta.publish_regular_file_overlay_to_base_if_matches(published_attr.ino, 1)
                .expect("publish prefix to base")
        );

        let mut ready_attr = meta
            .get_attr(published_attr.ino)
            .expect("load published attr");
        ready_attr.size = 2_097_275;
        ready_attr.committed_size = ready_attr.size;
        ready_attr.content_epoch = 2;
        ready_attr.committed_content_epoch = 2;
        ready_attr.upload_state = UploadState::Ready;
        meta.set_attr(&ready_attr)
            .expect("seed sparse ready attr with published prefix");

        let port = VfsUploadMetaPort { vfs: vfs.clone() };
        let rebased_epoch = rt
            .block_on(port.reattach_uploaded_object_if_uncovered(
                ready_attr.ino,
                3,
                materialized_upload_object,
                ObjectFileMapping::whole(0, materialized_len),
                vfs.block_size,
            ))
            .expect("reattach materialized sparse upload");

        assert_eq!(
            rebased_epoch,
            Some(3),
            "a materialized sparse stale upload should be restored over holes without replacing existing base data"
        );
        let spans = meta
            .lookup_regular_file_slices(ready_attr.ino, 0, materialized_len)
            .expect("load rebased sparse graph");
        assert!(
            spans.iter().any(|span| {
                span.source == ResolvedSliceSource::Base
                    && span.range == SliceRange::new(0, prefix_len).expect("prefix range")
                    && span
                        .payload
                        .as_ref()
                        .is_some_and(|payload| payload.object_id == published_prefix_object)
            }),
            "the already-published prefix must stay backed by the original base object"
        );

        let rebased_payloads = spans
            .iter()
            .filter_map(|span| {
                let payload = span.payload.as_ref()?;
                (payload.object_id == materialized_upload_object).then_some((span, payload))
            })
            .collect::<Vec<_>>();
        assert_eq!(rebased_payloads.len(), 1);
        let (span, payload) = rebased_payloads[0];
        assert_eq!(span.source, ResolvedSliceSource::Overlay);
        assert_eq!(
            span.range,
            SliceRange::new(prefix_len, u32::try_from(materialized_len).unwrap())
                .expect("tail range")
        );
        assert_eq!(payload.offset, prefix_len);
        assert_eq!(
            payload.length,
            u32::try_from(materialized_len - u64::from(prefix_len)).unwrap()
        );

        assert!(
            meta.publish_regular_file_overlay_to_base_if_matches(ready_attr.ino, 3)
                .expect("publish rebased sparse upload")
        );
        let published_spans = meta
            .lookup_regular_file_slices(ready_attr.ino, 0, materialized_len)
            .expect("load published sparse graph");
        assert!(
            published_spans.iter().any(|span| {
                span.source == ResolvedSliceSource::Base
                    && span.range == SliceRange::new(0, prefix_len).expect("prefix range")
                    && span
                        .payload
                        .as_ref()
                        .is_some_and(|payload| payload.object_id == published_prefix_object)
            }),
            "publishing the rebased sparse upload must keep the original prefix object"
        );
        assert!(
            published_spans.iter().any(|span| {
                span.source == ResolvedSliceSource::Base
                    && span.range
                        == SliceRange::new(prefix_len, u32::try_from(materialized_len).unwrap())
                            .expect("tail range")
                    && span.payload.as_ref().is_some_and(|payload| {
                        payload.object_id == materialized_upload_object
                            && payload.offset == prefix_len
                            && payload.length
                                == u32::try_from(materialized_len - u64::from(prefix_len)).unwrap()
                    })
            }),
            "publishing the rebased sparse upload must retain the uploaded tail object"
        );
    }

    #[test]
    fn vfs_upload_meta_reattaches_newer_stale_upload_when_same_object_is_still_overlay() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "reattach-retained-stale-upload");
        let created = vfs
            .create(1, b"reattach-retained-stale-upload.bin", 0, 0, 0o644)
            .expect("create sparse file");
        let mut updating_attr = created;
        updating_attr.size = 1_048_831;
        updating_attr.committed_size = 233;
        updating_attr.content_epoch = 2;
        updating_attr.committed_content_epoch = 1;
        updating_attr.upload_state = UploadState::Updating;

        let mut slice = SliceRecord::new(
            SliceId(0),
            SliceOrder(0),
            SliceRange::new(1_048_569, 1_048_831).expect("boundary range"),
            PayloadRef::new_partial(6, 262),
        );
        slice.payload_state = PayloadRefState::LocalOnly;
        meta.flush_regular_file_overlay_slices_with_attr(
            updating_attr.ino,
            &[(ChunkId(0), vec![slice])],
            Some(&updating_attr),
        )
        .expect("seed retained local overlay");

        let port = VfsUploadMetaPort { vfs: vfs.clone() };
        let rebased_epoch = rt
            .block_on(port.reattach_uploaded_object_if_uncovered(
                updating_attr.ino,
                3,
                6,
                ObjectFileMapping::whole(1_048_569, 262),
                vfs.block_size,
            ))
            .expect("reattach uploaded payload");

        assert_eq!(
            rebased_epoch,
            Some(3),
            "a same-object LocalOnly span should not block post-PUT reattach"
        );
        let attr = meta.get_attr(updating_attr.ino).expect("load rebased attr");
        assert_eq!(attr.content_epoch, 3);
        assert_eq!(attr.committed_content_epoch, 1);
        assert!(
            meta.has_regular_file_overlay_object_if_matches(updating_attr.ino, 3, 6)
                .expect("rebased overlay object present"),
            "retained stale upload must become Uploaded in the current overlay epoch"
        );
    }

    /// SFS-922: an upload completing after two size changes still names an
    /// older epoch while its object already backs the current overlay. A
    /// rewrite advanced redb one epoch past the dirty attr of a pending
    /// extension, so the next commit clipped the accepted write to the old EOF.
    #[test]
    fn stale_upload_already_in_current_overlay_keeps_epoch_and_pending_extension() {
        use crate::{LocalSyncPolicy, OpenFlags, SetattrArgs};

        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "stale-upload-current-overlay");
        let _guard = rt.enter();
        rt.block_on(async {
            let ino = vfs
                .create(1, b"stale-upload-current-overlay.bin", 0, 0, 0o644)
                .expect("create file")
                .ino;
            let fh = vfs
                .open_file(ino, OpenFlags::RDWR, false)
                .expect("open handle");
            vfs.write_fh_with_deferred_materialize(
                fh,
                ino,
                0,
                &[1; 8_192],
                LocalSyncPolicy::Opportunistic,
            )
            .await
            .expect("write first payload");
            vfs.fsync_fh(fh).await.expect("commit first payload");
            let stale = vfs
                .pending_uploads_snapshot_for_inode(ino)
                .into_iter()
                .next()
                .expect("first payload queued for upload");
            let mapping = stale.file_mapping.expect("contiguous upload mapping");

            // Growth with queued publish work opens a new epoch each time.
            vfs.setattr_with_handle(Some(fh), ino, SetattrArgs::size_only(12_288))
                .expect("first growth");
            vfs.setattr_with_handle(Some(fh), ino, SetattrArgs::size_only(16_384))
                .expect("second growth");
            let grown = meta.get_attr(ino).expect("load grown attr");
            assert!(grown.content_epoch > stale.content_epoch);
            assert!(
                meta.has_regular_file_overlay_object_if_matches(
                    ino,
                    grown.content_epoch,
                    stale.object_id
                )
                .expect("scan overlay"),
                "the stale upload's object must still back the current overlay"
            );

            // An accepted extension normally stays in the dirty attr until the
            // next fsync; a background drain may already have committed it.
            vfs.write_fh_with_deferred_materialize(
                fh,
                ino,
                20_000,
                &[2; 1_000],
                LocalSyncPolicy::Opportunistic,
            )
            .await
            .expect("extend past metadata EOF");

            let port = VfsUploadMetaPort { vfs: vfs.clone() };
            let finalized = port
                .reattach_uploaded_object_if_uncovered(
                    ino,
                    stale.content_epoch,
                    stale.object_id,
                    mapping,
                    vfs.block_size,
                )
                .await
                .expect("reconcile stale upload");
            assert_eq!(finalized, Some(grown.content_epoch));
            // The extension may commit concurrently at the same epoch, so only
            // the epoch is stable here; size and bytes are checked after fsync.
            assert_eq!(
                meta.get_attr(ino)
                    .expect("load reconciled attr")
                    .content_epoch,
                grown.content_epoch,
                "an already-visible object must not advance the epoch behind foreground state"
            );
            assert!(
                meta.has_regular_file_overlay_object_if_matches(
                    ino,
                    grown.content_epoch,
                    stale.object_id
                )
                .expect("scan current overlay"),
                "the uploaded object must stay in the current overlay"
            );

            vfs.fsync_fh(fh).await.expect("commit extension");
            assert_eq!(vfs.getattr(ino).expect("getattr").size, 21_000);
            let mut head = vec![0; 8_192];
            assert_eq!(
                vfs.read_into_fh(fh, ino, 0, &mut head)
                    .await
                    .expect("read head"),
                8_192
            );
            assert_eq!(head, vec![1; 8_192]);
            let mut gap = vec![9; 11_808];
            assert_eq!(
                vfs.read_into_fh(fh, ino, 8_192, &mut gap)
                    .await
                    .expect("read gap"),
                11_808
            );
            assert_eq!(gap, vec![0; 11_808]);
            let mut tail = vec![0; 1_000];
            assert_eq!(
                vfs.read_into_fh(fh, ino, 20_000, &mut tail)
                    .await
                    .expect("read extension"),
                1_000
            );
            assert_eq!(tail, vec![2; 1_000]);
            vfs.release_fh(fh).await.expect("release handle");
        });
    }

    #[test]
    fn reattach_waits_for_file_session_and_observes_truncate_tombstone() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "reattach-observes-truncate");
        let _guard = rt.enter();
        rt.block_on(async {
            let mut attr = vfs
                .create(1, b"reattach-observes-truncate.bin", 0, 0, 0o644)
                .expect("create sparse file");
            let ino = attr.ino;
            attr.size = 64;
            attr.content_epoch = 1;
            meta.set_attr(&attr).expect("persist initial attr");

            let mut payload = SliceRecord::new(
                SliceId(0),
                SliceOrder(0),
                SliceRange::new(32, 36).expect("payload range"),
                PayloadRef::new_partial(6, 4),
            );
            payload.payload_state = PayloadRefState::LocalOnly;
            meta.flush_regular_file_overlay_slices_with_attr(
                ino,
                &[(ChunkId(0), vec![payload])],
                None,
            )
            .expect("seed upload payload");

            // Like production holders, retire the session on exit: the permit
            // releases its gate before its own bookkeeping, so the reattach
            // may finish while this holder still pins the session entry.
            let session_guard = vfs.file_session_cleanup(ino).with_permit(
                vfs.state
                    .file_session
                    .enter_op(ino, FileSessionOperation::Flush)
                    .await,
            );
            let upload_vfs = vfs.clone();
            let block_size = vfs.block_size;
            let reattach = tokio::spawn(async move {
                VfsUploadMetaPort { vfs: upload_vfs }
                    .reattach_uploaded_object_if_uncovered(
                        ino,
                        1,
                        6,
                        ObjectFileMapping::whole(32, 4),
                        block_size,
                    )
                    .await
            });

            tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    if vfs
                        .state
                        .file_session
                        .debug_snapshot(ino)
                        .is_some_and(|snapshot| snapshot.queued_ops > 0)
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("reattach should queue behind the file-session flush");

            let mut shrunk = meta.get_attr(ino).expect("load current attr");
            shrunk.size = 32;
            shrunk.content_epoch = 2;
            let tombstone = SliceRecord::tombstone(
                SliceId(0),
                SliceOrder(0),
                SliceRange::new(32, 36).expect("truncated range"),
            );
            meta.flush_regular_file_overlay_slices_with_attr(
                ino,
                &[(ChunkId(0), vec![tombstone])],
                Some(&shrunk),
            )
            .expect("commit truncate tombstone");

            let mut regrown = meta.get_attr(ino).expect("load truncated attr");
            regrown.size = 64;
            regrown.content_epoch = 3;
            meta.set_attr(&regrown).expect("extend after truncate");

            drop(session_guard);
            assert_eq!(
                reattach
                    .await
                    .expect("reattach task")
                    .expect("reattach call"),
                None
            );

            let final_attr = meta.get_attr(ino).expect("load final attr");
            assert_eq!((final_attr.size, final_attr.content_epoch), (64, 3));
            let spans = meta
                .lookup_regular_file_slices(ino, 32, 4)
                .expect("lookup truncated range");
            assert!(
                spans
                    .iter()
                    .all(|span| span.source == ResolvedSliceSource::OverlayTombstone),
                "stale upload must not replace a truncate tombstone: {spans:?}"
            );
            assert!(
                vfs.state.file_session.debug_snapshot(ino).is_none(),
                "reattach must retire its idle session after releasing the permit"
            );
        });
    }

    #[test]
    fn vfs_upload_meta_reattaches_stale_sparse_growth_over_older_short_attr() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "reattach-stale-sparse-growth");
        let created = vfs
            .create(1, b"reattach-stale-sparse-growth.bin", 0, 0, 0o644)
            .expect("create sparse file");
        let mut short_attr = created;
        short_attr.size = 233;
        short_attr.committed_size = short_attr.size;
        short_attr.content_epoch = 1;
        short_attr.committed_content_epoch = 1;
        short_attr.upload_state = UploadState::Ready;
        meta.set_attr(&short_attr)
            .expect("seed older short published attr");

        let port = VfsUploadMetaPort { vfs: vfs.clone() };
        let object_id = 6;
        let tail_offset = 1_048_569;
        let tail_len = 262;
        let rebased_epoch = rt
            .block_on(port.reattach_uploaded_object_if_uncovered(
                short_attr.ino,
                2,
                object_id,
                ObjectFileMapping::whole(tail_offset, tail_len),
                vfs.block_size,
            ))
            .expect("reattach stale sparse growth");

        assert_eq!(
            rebased_epoch,
            Some(2),
            "an uploaded sparse write from a newer epoch must restore EOF when an older attr won the race"
        );
        let attr = meta.get_attr(short_attr.ino).expect("load rebased attr");
        assert_eq!(attr.size, tail_offset + tail_len);
        assert_eq!(attr.content_epoch, 2);
        assert!(
            meta.has_regular_file_overlay_object_if_matches(short_attr.ino, 2, object_id)
                .expect("rebased sparse object present"),
            "stale sparse upload must be retained in the rebased overlay"
        );
    }

    #[test]
    fn vfs_upload_meta_reattaches_only_known_bytes_of_a_packed_object() {
        use crate::vfs::overlay::ObjectUploadGeometry;

        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "reattach-packed-survivor");
        let mut attr = vfs
            .create(1, b"reattach-packed-survivor.bin", 0, 0, 0o644)
            .expect("create packed file");
        attr.size = 64;
        attr.content_epoch = 1;
        meta.set_attr(&attr).expect("seed holes at the stale epoch");

        // Object 7 packs file 0, 32 and 16 at object offsets 0, 4 and 8.
        let mut packed = ObjectUploadGeometry::new(0, 0, 4);
        packed.include(ObjectUploadGeometry::new(32, 4, 4));
        packed.include(ObjectUploadGeometry::new(16, 8, 4));
        assert_eq!(packed.file_mapping(), None);
        // Only the file-32 segment survived, so only its bytes have a known position.
        let mapping = ObjectUploadGeometry::new(32, 4, 4)
            .file_mapping()
            .expect("one segment maps");

        let port = VfsUploadMetaPort { vfs: vfs.clone() };
        let rebased_epoch = rt
            .block_on(port.reattach_uploaded_object_if_uncovered(
                attr.ino,
                2,
                7,
                mapping,
                vfs.block_size,
            ))
            .expect("reattach packed survivor");

        assert_eq!(rebased_epoch, Some(2));
        let mapped = meta
            .lookup_regular_file_slices(attr.ino, 0, 64)
            .expect("lookup rebased slices")
            .into_iter()
            .filter_map(|span| {
                span.payload.map(|payload| {
                    (
                        chunk_start_offset(span.chunk_id, DEFAULT_CHUNK_SIZE)
                            + u64::from(span.range.start),
                        span.range.end - span.range.start,
                        payload.object_id,
                        payload.offset,
                    )
                })
            })
            .collect::<Vec<_>>();
        assert_eq!(
            mapped,
            vec![(32, 4, 7, 4)],
            "holes beside the survivor must not receive other segments' bytes"
        );
    }

    fn processor_fixture() -> (
        FakeProcessor,
        FakeCoordinator,
        FakeLocalPayloads,
        FakeMeta,
        FakeRemote,
        FakeShutdown,
        FakePolicy,
    ) {
        let pending_inodes = Arc::new(Mutex::new(HashSet::new()));
        let trace = FakeUploadTrace::default();
        let coordinator = FakeCoordinator {
            trace: trace.clone(),
            pending_inodes: pending_inodes.clone(),
            ..FakeCoordinator::default()
        };
        let local_payloads = FakeLocalPayloads {
            trace: trace.clone(),
            ..FakeLocalPayloads::default()
        };
        let meta = FakeMeta {
            trace: trace.clone(),
            ..FakeMeta::default()
        };
        let remote = FakeRemote {
            trace: trace.clone(),
            ..FakeRemote::default()
        };
        let shutdown = FakeShutdown {
            trace: trace.clone(),
            pending_inodes: pending_inodes.clone(),
            ..FakeShutdown::default()
        };
        let policy = FakePolicy {
            trace,
            ..FakePolicy::default()
        };
        let processor = UploadProcessor {
            coordinator: coordinator.clone(),
            local_payloads: local_payloads.clone(),
            meta: meta.clone(),
            remote: remote.clone(),
            shutdown: shutdown.clone(),
            policy: policy.clone(),
            block_size: 4096,
            upload_requeue_base: Duration::ZERO,
            upload_requeue_max: Duration::ZERO,
        };
        (
            processor,
            coordinator,
            local_payloads,
            meta,
            remote,
            shutdown,
            policy,
        )
    }

    fn make_pending_upload() -> PendingUpload {
        PendingUpload {
            ino: 11,
            offset: 0,
            file_mapping: Some(ObjectFileMapping::whole(0, b"hello".len() as u64)),
            object_id: 77,
            payload_len: b"hello".len() as u64,
            content_epoch: 3,
            created_unix_ms: 0,
            not_before_unix_ms: 0,
            retry_count: 0,
        }
    }

    #[test]
    fn process_upload_records_only_matching_whole_payload_checksums() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "upload-checksums");
        let hello_xxh64 = 0x26c7827d889f6da3;
        let cases = [
            (Bytes::from_static(b"hello"), false, Some(hello_xxh64)),
            (Bytes::from(vec![0; CLOUD_FRAGMENT_SIZE + 1]), false, None),
            (Bytes::from_static(b"hello"), true, None),
        ];

        rt.block_on(async {
            for (i, (payload, stale_stage, _)) in cases.iter().enumerate() {
                let (fixture, coordinator, _, meta, remote, _, _) = processor_fixture();
                let mut op = make_pending_upload();
                op.object_id += i as u64;
                op.payload_len = payload.len() as u64;
                op.file_mapping = Some(ObjectFileMapping::whole(0, op.payload_len));
                coordinator.pending_inodes.lock().insert(op.ino);
                meta.attrs
                    .lock()
                    .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
                meta.overlay_objects
                    .lock()
                    .insert(op.ino, HashSet::from([op.object_id]));
                vfs.payload_store_put_async(op.object_id, payload.clone(), false)
                    .await
                    .unwrap();
                if *stale_stage {
                    vfs.upload_stage_link_batch_async(vec![op.object_id])
                        .await
                        .unwrap();
                    vfs.payload_store_put_async(op.object_id, Bytes::from_static(b"world"), false)
                        .await
                        .unwrap();
                    assert_eq!(
                        vfs.upload_stage_get_async(op.object_id)
                            .await
                            .unwrap()
                            .as_ref(),
                        Some(payload),
                    );
                }

                let expected_checksum = if payload.len() <= CLOUD_FRAGMENT_SIZE {
                    let stfs =
                        studiofs_data::object::create_object_buffer(payload.clone()).unwrap();
                    Some(
                        studiofs_data::object::ObjectHeader::from_bytes(&stfs.current())
                            .unwrap()
                            .checksum,
                    )
                } else {
                    None
                };
                *remote.upload_result.lock() = Some(UploadPutOutcome::Uploaded(expected_checksum));
                let processor = UploadProcessor {
                    coordinator: fixture.coordinator,
                    local_payloads: VfsUploadLocalPayloadPort { vfs: vfs.clone() },
                    meta: fixture.meta,
                    remote: fixture.remote,
                    shutdown: fixture.shutdown,
                    policy: fixture.policy,
                    block_size: vfs.block_size,
                    upload_requeue_base: Duration::ZERO,
                    upload_requeue_max: Duration::ZERO,
                };
                assert_eq!(processor.process_upload(op).await, UploadOutcome::Completed);
            }
        });
        drop(vfs);
        drop(rt);

        let layout = studiofs_cache::LocalPayloadLayout::from_cache_root(tmp.path().join("cache"));
        let index = studiofs_cache::runtime::CacheIndex::open(layout.redb_index_path).unwrap();
        for (i, (_, _, expected)) in cases.into_iter().enumerate() {
            let object_id = make_pending_upload().object_id + i as u64;
            let entry = index.get_entry(object_id).unwrap().unwrap();
            assert_eq!(entry.xxh64, expected, "object {object_id}");
        }
    }

    #[tokio::test]
    async fn process_upload_preserves_local_payload_on_attr_storage_error() {
        let (processor, coordinator, local, meta, _, _, _) = processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        *meta.attr_error.lock() = Some(VfsError::Meta(studiofs_meta::MetaError::Storage(
            "transient attribute read failure".into(),
        )));

        let outcome = processor.process_upload(op.clone()).await;

        assert!(local.upload_stage_removed.lock().is_empty());
        assert!(local.removed.lock().is_empty());
        assert!(local.upload_hot_removed.lock().is_empty());
        assert!(coordinator.cancelled.lock().is_empty());
        assert_eq!(outcome, UploadOutcome::Requeued);
        let requeued = coordinator.requeued.lock();
        assert_eq!(requeued.len(), 1);
        assert_eq!(requeued[0].object_id, op.object_id);
        assert_eq!(requeued[0].retry_count, op.retry_count + 1);
    }

    #[tokio::test]
    async fn process_upload_cancels_when_attr_reports_missing_inode() {
        let (processor, coordinator, local, meta, _, _, _) = processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        *meta.attr_error.lock() = Some(VfsError::Meta(studiofs_meta::MetaError::InodeNotFound(
            op.ino,
        )));

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::CancelledDeleted);
        assert_eq!(local.removed.lock().as_slice(), &[op.object_id]);
        assert_eq!(coordinator.cancelled.lock().as_slice(), &[op.object_id]);
    }

    #[tokio::test]
    async fn cancel_stale_upload_preserves_local_payload_on_attr_error() {
        let (processor, coordinator, local, meta, _, _, _) = processor_fixture();
        let op = make_pending_upload();
        *meta.attr_error.lock() = Some(VfsError::Other("metadata task failed".into()));

        let result = processor.cancel_stale_upload(&op).await;

        assert!(matches!(result, Err(VfsError::Other(_))));
        assert!(local.upload_stage_removed.lock().is_empty());
        assert!(local.removed.lock().is_empty());
        assert!(local.upload_hot_removed.lock().is_empty());
        assert!(coordinator.cancelled.lock().is_empty());
    }

    #[tokio::test]
    async fn process_upload_requeues_transient_failures() {
        let (mut processor, coordinator, local_payloads, meta, remote, shutdown, policy) =
            processor_fixture();
        let op = make_pending_upload();
        let before_retry = now_unix_millis();
        processor.upload_requeue_base = Duration::from_millis(50);
        processor.upload_requeue_max = Duration::from_millis(50);
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));
        *remote.upload_result.lock() =
            Some(UploadPutOutcome::Failed(VfsError::Other("boom".into())));

        let outcome = processor.process_upload(op).await;

        assert_eq!(outcome, UploadOutcome::Requeued);
        assert_eq!(local_payloads.failed.lock().as_slice(), &[77]);
        assert_eq!(policy.sticky_errors.lock().len(), 1);
        assert_eq!(shutdown.requeues.load(Ordering::Relaxed), 1);
        let requeued = coordinator.requeued.lock();
        assert_eq!(requeued.len(), 1);
        assert_eq!(requeued[0].retry_count, 1);
        assert!(requeued[0].not_before_unix_ms >= before_retry.saturating_add(40));
        assert!(shutdown.released_tokens.lock().is_empty());
    }

    #[tokio::test]
    async fn process_upload_does_not_gate_completion_on_post_put_visibility() {
        let (processor, coordinator, _local_payloads, meta, remote, _shutdown, _policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));
        *remote.visibility_after_upload.lock() = Some(RemoteVisibility::NotVisible);

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Completed);
        assert_eq!(remote.visibility_checks.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn process_upload_requeues_when_supersede_token_cancels_active_upload() {
        let (processor, coordinator, local_payloads, meta, _remote, shutdown, policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));
        shutdown.upload_cancel_token.cancel();

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Requeued);
        assert_eq!(coordinator.requeued.lock().len(), 1);
        assert_eq!(coordinator.requeued.lock()[0].object_id, op.object_id);
        assert!(coordinator.completed.lock().is_empty());
        assert!(coordinator.cancelled.lock().is_empty());
        assert!(local_payloads.failed.lock().is_empty());
        assert!(policy.sticky_errors.lock().is_empty());
    }

    #[tokio::test]
    async fn process_upload_ignores_read_error_after_supersede_cancellation() {
        let (processor, coordinator, local_payloads, meta, _remote, shutdown, policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));
        local_payloads
            .fail_read_for_upload
            .store(true, Ordering::Relaxed);
        *local_payloads.cancel_token_during_read.lock() =
            Some(shutdown.upload_cancel_token.clone());

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Requeued);
        assert!(coordinator.completed.lock().is_empty());
        assert!(coordinator.cancelled.lock().is_empty());
        assert!(local_payloads.failed.lock().is_empty());
        assert!(policy.sticky_errors.lock().is_empty());
    }

    #[test]
    fn process_upload_does_not_poison_inode_when_cancel_cleanup_removes_staged_payload() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "cancel-removes-stage-during-read");

        rt.block_on(async {
            let attr = vfs
                .create(1, b"cancel-removes-stage-during-read.bin", 0, 0, 0o644)
                .expect("create test file");
            let ino = attr.ino;
            vfs.write(ino, 0, b"payload bytes")
                .await
                .expect("write local payload");
            vfs.flush(ino).await.expect("stage upload payload");
            let op = vfs
                .pending_uploads_snapshot_for_inode(ino)
                .into_iter()
                .next()
                .expect("flush queues an upload");
            let object_id = op.object_id;

            let read_entered = Arc::new(tokio::sync::Notify::new());
            let release_read = Arc::new(tokio::sync::Notify::new());
            let processor = UploadProcessor {
                coordinator: VfsCachedStorePort { vfs: vfs.clone() },
                local_payloads: GatedVfsUploadLocalPayloadPort {
                    inner: VfsUploadLocalPayloadPort { vfs: vfs.clone() },
                    read_entered: read_entered.clone(),
                    release_read: release_read.clone(),
                },
                meta: VfsUploadMetaPort { vfs: vfs.clone() },
                remote: FakeRemote::default(),
                shutdown: VfsUploadShutdownPort { vfs: vfs.clone() },
                policy: VfsUploadPolicyPort { vfs: vfs.clone() },
                block_size: vfs.block_size,
                upload_requeue_base: Duration::ZERO,
                upload_requeue_max: Duration::ZERO,
            };
            let upload = tokio::spawn(async move { processor.process_upload(op.clone()).await });
            tokio::time::timeout(Duration::from_secs(2), read_entered.notified())
                .await
                .expect("worker reached the local payload read");

            // Exercise the real queue/token cancellation and local payload cleanup
            // while the worker is poised to read the staged object.
            vfs.cancel_pending_uploads_for_inode(ino);
            vfs.cached_store().remove_hot_upload(object_id);
            vfs.cached_store()
                .remove_staged_upload(object_id)
                .expect("remove staged payload");
            vfs.cached_store()
                .remove(object_id)
                .expect("remove local payload");
            release_read.notify_one();

            let outcome = tokio::time::timeout(Duration::from_secs(2), upload)
                .await
                .expect("upload cancellation completes")
                .expect("upload processor task");
            assert_eq!(outcome, UploadOutcome::CancelledStale);
            assert_eq!(vfs.cached_store().pending_upload_count(), 0);
            assert!(
                !vfs.state
                    .upload
                    .upload_sticky_errors
                    .lock()
                    .contains_key(&ino),
                "superseded payload cleanup must not publish a sticky inode error"
            );
        });
    }

    #[test]
    fn process_upload_retained_restore_cancels_already_dequeued_upload() {
        use studiofs_meta::trash::MetaVolumeSettings;
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) =
            make_unstarted_test_vfs(&tmp, "retained-restore-already-dequeued-worker");

        rt.block_on(async {
            meta.compare_and_set_trash_days(0, 7).unwrap().unwrap();
            let store = vfs.mkdir(1, b"private", 0, 0, 0o700).expect("mkdir store");
            let file = vfs
                .create(1, b"source.bin", 0, 0, 0o644)
                .expect("create source");
            vfs.write(file.ino, 0, b"BEFORE")
                .await
                .expect("write local payload");
            vfs.fsync(file.ino, false)
                .await
                .expect("stage upload payload");
            let old_epoch = meta.get_attr(file.ino).unwrap().content_epoch;
            let old_objects = meta.get_regular_file_overlay_object_ids(file.ino).unwrap();
            assert_eq!(old_objects.len(), 1);
            vfs.queue_epoch_finalization(file.ino, old_epoch);
            let sticky_ino = file.ino;
            let hook_vfs = Arc::clone(&vfs);
            *vfs.retained_restore_hook.lock() = Some(Arc::new(move |_vfs, stage| {
                let hook_vfs = Arc::clone(&hook_vfs);
                Box::pin(async move {
                    if stage == crate::vfs::RetainedRestoreStage::CopyRead {
                        hook_vfs.mark_upload_sticky_error(
                            sticky_ino,
                            &VfsError::Other("pre-restore upload error".to_string()),
                        );
                    }
                })
            }));

            let receipt = meta.next_inode().unwrap();
            meta.retain_namespace_entry(1, b"source.bin", store.ino, receipt)
                .unwrap();

            let ops = vfs
                .cached_store()
                .claim_pending_uploads(8, Duration::ZERO, &HashSet::new());
            assert_eq!(ops.len(), 1);
            let op = ops.into_iter().next().unwrap();
            assert_eq!(op.ino, file.ino);
            assert_eq!(op.object_id, old_objects[0]);

            let read_entered = Arc::new(tokio::sync::Notify::new());
            let release_read = Arc::new(tokio::sync::Notify::new());
            let processor = UploadProcessor {
                coordinator: VfsCachedStorePort { vfs: vfs.clone() },
                local_payloads: GatedVfsUploadLocalPayloadPort {
                    inner: VfsUploadLocalPayloadPort { vfs: vfs.clone() },
                    read_entered: read_entered.clone(),
                    release_read: release_read.clone(),
                },
                meta: VfsUploadMetaPort { vfs: vfs.clone() },
                remote: FakeRemote::default(),
                shutdown: VfsUploadShutdownPort { vfs: vfs.clone() },
                policy: VfsUploadPolicyPort { vfs: vfs.clone() },
                block_size: vfs.block_size,
                upload_requeue_base: Duration::ZERO,
                upload_requeue_max: Duration::ZERO,
            };
            let upload = tokio::spawn(async move { processor.process_upload(op).await });
            tokio::time::timeout(Duration::from_secs(2), read_entered.notified())
                .await
                .expect("worker dequeued upload and reached local payload read");

            vfs.restore_retained_entry(meta.as_ref(), receipt, 1, b"restored.bin")
                .await
                .expect("restore while pre-restore upload is dequeued");
            *vfs.retained_restore_hook.lock() = None;
            release_read.notify_one();

            let outcome = tokio::time::timeout(Duration::from_secs(2), upload)
                .await
                .expect("in-flight upload exits after restore cancellation")
                .expect("upload task");
            assert_eq!(outcome, UploadOutcome::Shutdown);

            let new_epoch = meta.get_attr(file.ino).unwrap().content_epoch;
            let new_objects = meta.get_regular_file_overlay_object_ids(file.ino).unwrap();
            assert_eq!(new_objects.len(), 1);
            assert_ne!(new_objects[0], old_objects[0]);

            let retired = vfs.cached_store().retired_uploads();
            let retired_for_ino = retired
                .get(&file.ino)
                .expect("cancelled dequeued upload must be retired for sweep");
            assert!(retired_for_ino.contains(&old_objects[0]));
            assert!(vfs.has_local_payload(old_objects[0]));
            assert!(vfs.ensure_no_upload_sticky_error(file.ino).is_ok());
            assert!(
                !vfs.state
                    .upload
                    .pending_epoch_finalizations
                    .lock()
                    .iter()
                    .any(|(ino, pending_epoch)| *ino == file.ino && *pending_epoch < new_epoch)
            );
            assert_eq!(
                vfs.pending_uploads_for_inode(file.ino),
                vec![(0, new_objects[0], new_epoch)]
            );
            assert_eq!(
                vfs.live_extent_records_for_inode(file.ino),
                vec![(0, new_objects[0], new_epoch)]
            );
            vfs.shutdown(Duration::ZERO).await.unwrap();
        });
    }

    #[tokio::test]
    async fn process_upload_cancels_deleted_inodes_before_reading() {
        let (processor, coordinator, local_payloads, _meta, _remote, shutdown, _policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        shutdown.deleted_inodes.lock().insert(op.ino);

        let outcome = processor.process_upload(op).await;

        assert_eq!(outcome, UploadOutcome::CancelledDeleted);
        assert_eq!(coordinator.cancelled.lock().as_slice(), &[77]);
        assert_eq!(local_payloads.removed.lock().as_slice(), &[77]);
        assert_eq!(shutdown.canceled_deleted.load(Ordering::Relaxed), 1);
        assert_eq!(shutdown.released_tokens.lock().as_slice(), &[11]);
    }

    #[tokio::test]
    async fn process_upload_requeues_deleted_inode_when_local_cleanup_fails() {
        let (processor, coordinator, local_payloads, _meta, _remote, shutdown, _policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        shutdown.deleted_inodes.lock().insert(op.ino);
        local_payloads.fail_remove.store(true, Ordering::Relaxed);

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Requeued);
        assert!(coordinator.cancelled.lock().is_empty());
        assert_eq!(coordinator.requeued.lock().len(), 1);
        assert_eq!(coordinator.requeued.lock()[0].object_id, op.object_id);
        assert_eq!(shutdown.canceled_deleted.load(Ordering::Relaxed), 0);
        assert!(shutdown.deleted_inodes.lock().contains(&op.ino));
    }

    #[tokio::test]
    async fn process_upload_cancels_deleted_inode_after_remote_put_before_uploaded_mark() {
        let (processor, coordinator, local_payloads, meta, remote, shutdown, policy) =
            processor_fixture();
        let op = make_pending_upload();
        let ino = op.ino;
        let content_epoch = op.content_epoch;
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));
        *remote.mark_deleted_after_upload.lock() = Some((shutdown.clone(), op.ino));

        let outcome = processor.process_upload(op).await;

        assert_eq!(outcome, UploadOutcome::CancelledDeleted);
        assert_eq!(coordinator.cancelled.lock().as_slice(), &[77]);
        assert_eq!(local_payloads.removed.lock().as_slice(), &[77]);
        assert!(meta.uploaded_overlay_objects.lock().is_empty());
        assert_eq!(
            *policy.finalized_upload_epochs.lock(),
            vec![(ino, content_epoch)]
        );
        assert_eq!(shutdown.canceled_deleted.load(Ordering::Relaxed), 1);
        assert_eq!(shutdown.released_tokens.lock().as_slice(), &[11]);
    }

    #[tokio::test]
    async fn process_upload_reconciles_supersede_cancel_after_remote_put() {
        let (processor, coordinator, local_payloads, meta, remote, shutdown, policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));
        remote
            .cancel_token_after_upload
            .store(true, Ordering::Relaxed);
        let upload_cancel_token = CancellationToken::new();

        let outcome = processor
            .process_single_upload(&op, 0, &upload_cancel_token)
            .await
            .expect("process upload");

        assert_eq!(outcome, SingleUploadOutcome::Completed);
        assert!(upload_cancel_token.is_cancelled());
        assert_eq!(coordinator.completed.lock().as_slice(), &[op.object_id]);
        assert_eq!(
            meta.uploaded_overlay_objects.lock().as_slice(),
            &[(op.ino, op.content_epoch, op.object_id)],
            "post-PUT supersede cancellation must still persist uploaded metadata"
        );
        assert!(meta.pending_deletions.lock().is_empty());
        assert_eq!(local_payloads.uploaded.lock().as_slice(), &[op.object_id]);
        assert!(local_payloads.removed.lock().is_empty());
        assert_eq!(shutdown.canceled_stale.load(Ordering::Relaxed), 0);
        assert_eq!(
            policy.finalized_upload_epochs.lock().as_slice(),
            &[(op.ino, op.content_epoch)]
        );
    }

    #[tokio::test]
    async fn deleted_upload_cleanup_finalizes_completed_upload_epoch_not_fresh_attr_epoch() {
        let (processor, coordinator, _local_payloads, meta, _remote, shutdown, policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        shutdown.deleted_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch + 1)));

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::CancelledDeleted);
        assert_eq!(
            *policy.finalized_upload_epochs.lock(),
            vec![(op.ino, op.content_epoch)],
            "deleted-upload cleanup must finalize the completed upload epoch, not a newer attr epoch"
        );
    }

    #[tokio::test]
    async fn process_upload_cancels_stale_content_epoch() {
        let (processor, coordinator, local_payloads, meta, _remote, shutdown, _policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch + 1)));

        let outcome = processor.process_upload(op).await;

        assert_eq!(outcome, UploadOutcome::CancelledStale);
        assert_eq!(coordinator.cancelled.lock().as_slice(), &[77]);
        assert_eq!(local_payloads.removed.lock().as_slice(), &[77]);
        assert_eq!(shutdown.canceled_stale.load(Ordering::Relaxed), 1);
        assert_eq!(shutdown.released_tokens.lock().as_slice(), &[11]);
    }

    #[tokio::test]
    async fn process_upload_rechecks_stale_payload_reference_under_inode_gate() {
        let (processor, coordinator, local_payloads, meta, _remote, shutdown, _policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch + 1)));
        *meta.restore_overlay_on_gate.lock() = Some((op.ino, op.object_id));

        let outcome = processor.process_upload(op).await;

        assert_eq!(outcome, UploadOutcome::CancelledStale);
        assert!(
            local_payloads.removed.lock().is_empty(),
            "a payload a truncate rollback re-referenced must survive stale cancellation"
        );
        assert_eq!(shutdown.canceled_stale.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn process_upload_requeues_stale_upload_when_local_cleanup_fails() {
        let (processor, coordinator, local_payloads, meta, _remote, shutdown, _policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch + 1)));
        local_payloads.fail_remove.store(true, Ordering::Relaxed);

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Requeued);
        assert!(coordinator.cancelled.lock().is_empty());
        assert_eq!(coordinator.requeued.lock().len(), 1);
        assert_eq!(coordinator.requeued.lock()[0].object_id, op.object_id);
        assert_eq!(shutdown.canceled_stale.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn packed_upload_never_reattaches_a_contiguous_file_range() {
        let (processor, _coordinator, _local_payloads, meta, _remote, _shutdown, _policy) =
            processor_fixture();
        let op = PendingUpload {
            file_mapping: None,
            ..make_pending_upload()
        };
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch + 1)));
        *meta.reattach_epoch.lock() = Some(op.content_epoch + 1);

        assert!(
            processor
                .reconcile_uploaded_object_metadata(&op)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            processor
                .protect_stale_upload_if_covered(&op, None)
                .await
                .unwrap(),
            StaleUploadDisposition::Uncovered
        );
        assert!(
            meta.reattached_uploads.lock().is_empty(),
            "packed bytes have no contiguous file mapping"
        );
    }

    #[tokio::test]
    async fn process_upload_requeues_pre_put_stale_content_epoch_when_payload_can_reattach() {
        let (processor, coordinator, local_payloads, meta, _remote, shutdown, _policy) =
            processor_fixture();
        let op = make_pending_upload();
        let rebased_epoch = op.content_epoch + 1;
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, rebased_epoch)));
        *meta.reattach_epoch.lock() = Some(rebased_epoch);

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Requeued);
        assert!(coordinator.cancelled.lock().is_empty());
        assert!(local_payloads.removed.lock().is_empty());
        assert_eq!(shutdown.canceled_stale.load(Ordering::Relaxed), 0);
        assert_eq!(shutdown.requeues.load(Ordering::Relaxed), 1);
        assert_eq!(
            meta.reattached_uploads.lock().as_slice(),
            &[(
                op.ino,
                op.content_epoch,
                op.object_id,
                op.file_mapping.unwrap(),
                4096
            )]
        );
        let requeued = coordinator.requeued.lock();
        assert_eq!(requeued.len(), 1);
        assert_eq!(requeued[0].object_id, op.object_id);
        assert_eq!(requeued[0].content_epoch, rebased_epoch);
    }

    #[tokio::test]
    async fn process_upload_requeues_pre_put_stale_epoch_when_payload_is_still_current() {
        let (processor, coordinator, local_payloads, meta, _remote, shutdown, _policy) =
            processor_fixture();
        let op = make_pending_upload();
        let current_epoch = op.content_epoch + 1;
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, current_epoch)));
        meta.overlay_objects
            .lock()
            .entry(op.ino)
            .or_default()
            .insert(op.object_id);

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Requeued);
        assert!(coordinator.cancelled.lock().is_empty());
        assert!(local_payloads.removed.lock().is_empty());
        assert_eq!(shutdown.canceled_stale.load(Ordering::Relaxed), 0);
        assert_eq!(shutdown.requeues.load(Ordering::Relaxed), 1);
        let requeued = coordinator.requeued.lock();
        assert_eq!(requeued.len(), 1);
        assert_eq!(requeued[0].object_id, op.object_id);
        assert_eq!(requeued[0].content_epoch, current_epoch);
        assert!(
            meta.reattached_uploads.lock().is_empty(),
            "an object already present in the current overlay must be requeued without reattaching"
        );
    }

    #[tokio::test]
    async fn process_upload_keeps_overlay_payload_when_epoch_advances_during_stale_checks() {
        let (processor, coordinator, local_payloads, meta, _remote, shutdown, _policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch + 1)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));
        meta.advance_epoch_after_get_attr
            .store(true, Ordering::Relaxed);

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Requeued);
        assert!(
            local_payloads.removed.lock().is_empty(),
            "a payload the current overlay references must survive a concurrent epoch change"
        );
        assert!(coordinator.cancelled.lock().is_empty());
        assert_eq!(shutdown.canceled_stale.load(Ordering::Relaxed), 0);
        let requeued = coordinator.requeued.lock();
        assert_eq!(requeued.len(), 1);
        assert_eq!(requeued[0].object_id, op.object_id);
    }

    #[tokio::test]
    async fn process_upload_keeps_live_extent_during_pre_commit_metadata_gap() {
        let (processor, coordinator, local_payloads, meta, _remote, shutdown, policy) =
            processor_fixture();
        let op = make_pending_upload();
        let current_epoch = op.content_epoch + 1;
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, current_epoch)));
        policy
            .live_extent_epochs
            .lock()
            .insert((op.ino, op.object_id), current_epoch);

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Requeued);
        assert!(coordinator.cancelled.lock().is_empty());
        assert!(local_payloads.removed.lock().is_empty());
        assert!(local_payloads.upload_stage_removed.lock().is_empty());
        assert_eq!(shutdown.canceled_stale.load(Ordering::Relaxed), 0);
        let requeued = coordinator.requeued.lock();
        assert_eq!(requeued.len(), 1);
        assert_eq!(requeued[0].object_id, op.object_id);
        assert_eq!(requeued[0].content_epoch, current_epoch);
    }

    #[tokio::test]
    async fn process_upload_keeps_live_extent_when_attr_epoch_advances() {
        let (processor, coordinator, local_payloads, meta, _remote, shutdown, policy) =
            processor_fixture();
        let op = make_pending_upload();
        let current_epoch = op.content_epoch + 1;
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, current_epoch)));
        policy
            .live_extent_epochs
            .lock()
            .insert((op.ino, op.object_id), op.content_epoch);

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Requeued);
        assert!(coordinator.cancelled.lock().is_empty());
        assert!(local_payloads.removed.lock().is_empty());
        assert!(local_payloads.upload_stage_removed.lock().is_empty());
        assert_eq!(shutdown.canceled_stale.load(Ordering::Relaxed), 0);
        let requeued = coordinator.requeued.lock();
        assert_eq!(requeued.len(), 1);
        assert_eq!(requeued[0].object_id, op.object_id);
        assert_eq!(requeued[0].content_epoch, op.content_epoch);
    }

    #[tokio::test]
    async fn process_upload_requeues_post_put_live_extent_during_metadata_gap() {
        let (processor, coordinator, local_payloads, meta, remote, shutdown, policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));
        *remote.remove_overlay_after_upload.lock() = Some((meta.clone(), op.ino, op.object_id));
        *meta.reattach_epoch.lock() = None;
        policy
            .live_extent_epochs
            .lock()
            .insert((op.ino, op.object_id), op.content_epoch);

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Requeued);
        assert!(coordinator.completed.lock().is_empty());
        assert!(coordinator.cancelled.lock().is_empty());
        assert!(local_payloads.removed.lock().is_empty());
        assert!(local_payloads.uploaded.lock().is_empty());
        assert!(local_payloads.upload_stage_removed.lock().is_empty());
        assert!(meta.pending_deletions.lock().is_empty());
        assert_eq!(shutdown.requeues.load(Ordering::Relaxed), 1);
        assert_eq!(shutdown.canceled_stale_after_put.load(Ordering::Relaxed), 0);
        let requeued = coordinator.requeued.lock();
        assert_eq!(requeued.len(), 1);
        assert_eq!(requeued[0].object_id, op.object_id);
        assert_eq!(requeued[0].content_epoch, op.content_epoch);
        assert_eq!(requeued[0].retry_count, op.retry_count + 1);
    }

    #[tokio::test]
    async fn process_upload_preserves_post_put_live_extent_when_requeue_was_superseded() {
        let (processor, coordinator, local_payloads, meta, remote, shutdown, policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        coordinator
            .reject_rebased_requeue
            .store(true, Ordering::Relaxed);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));
        *remote.remove_overlay_after_upload.lock() = Some((meta.clone(), op.ino, op.object_id));
        *meta.reattach_epoch.lock() = None;
        policy
            .live_extent_epochs
            .lock()
            .insert((op.ino, op.object_id), op.content_epoch);

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Requeued);
        assert!(coordinator.completed.lock().is_empty());
        assert!(coordinator.cancelled.lock().is_empty());
        assert!(coordinator.requeued.lock().is_empty());
        assert_eq!(coordinator.submitted.lock().len(), 1);
        assert_eq!(coordinator.submitted.lock()[0].object_id, op.object_id);
        assert!(local_payloads.removed.lock().is_empty());
        assert!(local_payloads.uploaded.lock().is_empty());
        assert!(local_payloads.upload_stage_removed.lock().is_empty());
        assert!(meta.pending_deletions.lock().is_empty());
        assert_eq!(shutdown.canceled_stale_after_put.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn process_upload_records_durable_uploaded_progress_before_local_cleanup() {
        let (processor, coordinator, local_payloads, meta, remote, _shutdown, policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));

        let outcome = processor.process_upload(op).await;

        assert_eq!(outcome, UploadOutcome::Completed);
        assert_eq!(
            meta.uploaded_overlay_objects.lock().as_slice(),
            &[(11, 3, 77)],
            "successful upload should durably mark epoch/object progress before publish"
        );
        assert_eq!(local_payloads.uploaded.lock().as_slice(), &[77]);
        assert_eq!(local_payloads.upload_hot_removed.lock().as_slice(), &[77]);
        assert!(
            local_payloads.upload_stage_removed.lock().is_empty(),
            "publish-ready upload stage must remain until epoch publication"
        );
        assert_eq!(policy.refreshed.lock().as_slice(), &[11]);
        assert_eq!(
            remote.trace.events.lock().as_slice(),
            &[
                "remote_put",
                "local_metadata",
                "local_cleanup",
                "queue_completion",
                "epoch_finalization",
                "refresh_incarnation",
                "unpin",
            ],
            "upload lifecycle ordering must remain observable across all durable stages"
        );
    }

    #[tokio::test]
    async fn process_upload_does_not_complete_queue_when_local_transition_fails() {
        let (processor, coordinator, local_payloads, meta, _remote, _shutdown, _policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));
        local_payloads
            .fail_mark_uploaded
            .store(true, Ordering::Relaxed);

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Requeued);
        assert!(
            coordinator.completed.lock().is_empty(),
            "queue completion must follow successful local durable acceptance"
        );
        assert_eq!(coordinator.requeued.lock().len(), 1);
        assert_eq!(local_payloads.failed.lock().as_slice(), &[op.object_id]);
    }

    #[tokio::test]
    async fn process_upload_requeues_invalid_graph_when_failure_state_persistence_fails() {
        let (processor, coordinator, local_payloads, meta, remote, _shutdown, policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));
        policy.invalid_graph.store(true, Ordering::Relaxed);
        local_payloads
            .fail_mark_upload_failed
            .store(true, Ordering::Relaxed);
        *remote.upload_result.lock() = Some(UploadPutOutcome::Failed(VfsError::Other(
            "invalid regular-file graph".into(),
        )));

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Requeued);
        assert!(coordinator.cancelled.lock().is_empty());
        assert_eq!(coordinator.requeued.lock().len(), 1);
        assert!(policy.quarantines.lock().is_empty());
    }

    #[tokio::test]
    async fn process_upload_attempts_epoch_finalization_after_upload_completion() {
        let (processor, _coordinator, local_payloads, meta, _remote, _shutdown, policy) =
            processor_fixture();
        let op = make_pending_upload();
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Completed);
        assert_eq!(
            *policy.finalized_upload_epochs.lock(),
            vec![(op.ino, op.content_epoch)],
            "completed uploads must immediately drive epoch finalization so crash-replayed data becomes peer-visible"
        );
        assert!(
            !local_payloads
                .upload_stage_removed
                .lock()
                .contains(&op.object_id),
            "uploaded unpublished payloads must retain their local stage until publication"
        );
    }

    #[tokio::test]
    async fn process_upload_queues_epoch_finalization_before_refreshing_incarnation() {
        let (processor, _coordinator, _local_payloads, meta, remote, _shutdown, _policy) =
            processor_fixture();
        let op = make_pending_upload();
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));

        let outcome = processor.process_upload(op).await;

        assert_eq!(outcome, UploadOutcome::Completed);
        let events = remote.trace.events.lock();
        let refresh_index = events
            .iter()
            .position(|event| *event == "refresh_incarnation")
            .expect("upload completion should refresh incarnation state");
        let finalization_index = events
            .iter()
            .position(|event| *event == "epoch_finalization")
            .expect("upload completion should queue epoch finalization");
        assert!(
            finalization_index < refresh_index,
            "epoch finalization must be queued before metadata refresh can delay it: {events:?}"
        );
    }

    #[test]
    fn vfs_policy_keeps_finalization_queued_until_last_pending_inode_upload() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "finalize-last-pending");
        let ino = vfs
            .create(1, b"multi-block-upload.bin", 0, 0, 0o644)
            .expect("create test file")
            .ino;
        let content_epoch = 7;
        vfs.cached_store()
            .submit_upload(ino, 0, 7_101, content_epoch);
        vfs.cached_store()
            .submit_upload(ino, u64::from(vfs.block_size), 7_102, content_epoch);
        let policy = VfsUploadPolicyPort { vfs: vfs.clone() };
        let rt = Runtime::new().expect("test runtime");
        let pending = vfs.pending_uploads_snapshot();
        let first = pending
            .iter()
            .find(|op| op.object_id == 7_101)
            .expect("first pending upload")
            .clone();
        let second = pending
            .iter()
            .find(|op| op.object_id == 7_102)
            .expect("second pending upload")
            .clone();

        vfs.cached_store().complete_upload(&first);
        rt.block_on(policy.finalize_completed_upload_epoch(ino, content_epoch));
        assert!(
            vfs.state
                .upload
                .pending_epoch_finalizations
                .lock()
                .contains(&(ino, content_epoch)),
            "a completion while another upload is pending must keep an unverified finalization queued"
        );
        vfs.cached_store().complete_upload(&second);
        rt.block_on(policy.finalize_completed_upload_epoch(ino, content_epoch));
        assert_eq!(
            vfs.state
                .upload
                .pending_epoch_finalizations
                .lock()
                .iter()
                .copied()
                .collect::<Vec<_>>(),
            vec![(ino, content_epoch)],
            "the final pending upload should enqueue epoch finalization"
        );
    }

    #[test]
    fn upload_worker_drains_coalesced_wakeup_burst_without_losing_pending_ops() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "coalesced-worker-burst");
        let ino = 7_001;
        for object_id in 1..=1024 {
            vfs.cached_store()
                .submit_upload(ino, object_id * 4096, object_id, 1);
        }
        vfs.mark_inode_deleted_for_uploads(ino);
        let metrics = vfs.cached_store().cache_pipeline_metrics();
        assert_eq!(metrics.upload_queue.ingress_depth, 1);
        assert_eq!(metrics.upload_queue.ingress_coalesced, 1023);

        let channels = vfs
            .startup
            .claim_channels_for_start()
            .expect("claim startup channels")
            .expect("unstarted VFS should retain startup channels");
        drop(channels.prefetch_rx);

        rt.block_on(async {
            let worker =
                tokio::spawn(UploadLifecycleWorker::new(vfs.clone()).run(channels.upload_rx));
            assert!(
                vfs.wait_for_uploads_idle(Duration::from_secs(2)).await,
                "worker should terminally cancel every coalesced pending upload"
            );
            vfs.request_uploader_shutdown();
            tokio::time::timeout(Duration::from_secs(2), worker)
                .await
                .expect("upload worker should stop")
                .expect("upload worker task should not panic");
        });

        assert_eq!(vfs.cached_store().pending_upload_count(), 0);
    }

    #[test]
    fn pending_upload_window_leaves_future_retries_in_cache_and_admits_fresh_work() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "window-retry-admission");
        for object_id in 1..=40 {
            vfs.cached_store().submit_upload(7_001, 0, object_id, 1);
        }
        for mut op in vfs.pending_uploads_snapshot() {
            op.not_before_unix_ms = u64::MAX;
            op.retry_count = 1;
            assert!(vfs.cached_store().requeue_upload(op));
        }
        vfs.cached_store().submit_upload(7_002, 0, 41, 1);
        let worker = UploadLifecycleWorker::new(vfs.clone());
        let mut ready = ReadyUploads::default();
        let mut delayed = DelayedUploads::default();
        worker.fill_pending_upload_window(&mut ready, &mut delayed, 0, 8);
        assert_eq!(ready.pop_front().map(|op| op.object_id), Some(41));
        assert!(
            delayed.is_empty(),
            "future retries must not consume the window"
        );
        assert_eq!(vfs.cached_store().pending_upload_count(), 41);

        vfs.mark_inode_deleted_for_uploads(7_001);
        while worker.fill_pending_upload_window(&mut ready, &mut delayed, 0, 8) > 0 {}
        assert_eq!(vfs.cached_store().pending_upload_count(), 1);
        assert!(!vfs.cached_store().has_pending_uploads_for_ino(7_001));
    }

    #[test]
    fn upload_worker_dispatches_fresh_work_while_future_retries_wait_in_cache() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "retry-fresh-dispatch");
        for object_id in 1..=40 {
            vfs.cached_store().submit_upload(7_001, 0, object_id, 1);
        }
        for mut op in vfs.pending_uploads_snapshot() {
            op.not_before_unix_ms = u64::MAX;
            assert!(vfs.cached_store().requeue_upload(op));
        }
        vfs.cached_store().submit_upload(7_002, 0, 41, 1);
        let channels = vfs.startup.claim_channels_for_start().unwrap().unwrap();
        drop(channels.prefetch_rx);
        rt.block_on(async {
            let worker =
                tokio::spawn(UploadLifecycleWorker::new(vfs.clone()).run(channels.upload_rx));
            tokio::time::timeout(Duration::from_secs(2), async {
                while vfs.cached_store().has_pending_uploads_for_ino(7_002) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect(
                "fresh missing-inode upload should dispatch and cancel without waiting for retries",
            );
            assert_eq!(vfs.cached_store().pending_upload_count(), 40);
            vfs.mark_inode_deleted_for_uploads(7_001);
            assert!(vfs.wait_for_uploads_idle(Duration::from_secs(2)).await);
            vfs.request_uploader_shutdown();
            tokio::time::timeout(Duration::from_secs(2), worker)
                .await
                .unwrap()
                .unwrap();
        });
    }

    #[test]
    fn upload_worker_drains_future_retry_at_deadline_without_channel_wakeup() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "retry-deadline-wakeup");
        vfs.cached_store().submit_upload(7_001, 0, 1, 1);
        let mut op = vfs.pending_uploads_snapshot().pop().unwrap();
        let deadline = now_unix_millis().saturating_add(150);
        op.not_before_unix_ms = deadline;
        assert!(vfs.cached_store().requeue_upload(op));
        let mut channels = vfs.startup.claim_channels_for_start().unwrap().unwrap();
        channels
            .upload_rx
            .try_recv()
            .expect("consume the coalesced wakeup");
        drop(channels.prefetch_rx);
        rt.block_on(async {
            let worker =
                tokio::spawn(UploadLifecycleWorker::new(vfs.clone()).run(channels.upload_rx));
            assert!(vfs.wait_for_uploads_idle(Duration::from_secs(2)).await);
            assert!(
                now_unix_millis() >= deadline,
                "retry must not dispatch early"
            );
            vfs.request_uploader_shutdown();
            tokio::time::timeout(Duration::from_secs(2), worker)
                .await
                .unwrap()
                .unwrap();
        });
    }

    #[test]
    fn pending_upload_window_bounds_ready_delayed_and_active_descriptors() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "bounded-upload-window");
        let worker = UploadLifecycleWorker::new(vfs.clone());
        let mut ready = ReadyUploads::default();
        let mut delayed = DelayedUploads::default();
        for object_id in 1..=129 {
            vfs.cached_store().submit_upload(7_001, 0, object_id, 1);
        }
        let retry = PendingUpload {
            not_before_unix_ms: u64::MAX,
            retry_count: 3,
            ..make_pending_upload()
        };
        UploadLifecycleWorker::enqueue_pending_upload(
            &mut ready,
            &mut delayed,
            retry.clone(),
            Duration::ZERO,
        );
        let window = 8;
        let active = 2;
        assert_eq!(
            worker.fill_pending_upload_window(&mut ready, &mut delayed, active, window),
            5
        );
        assert_eq!(
            UploadLifecycleWorker::queued_upload_count(&ready, &delayed) + active,
            window
        );
        assert_eq!(
            worker.fill_pending_upload_window(&mut ready, &mut delayed, active, window),
            0
        );
        assert_eq!(delayed[&u64::MAX].front(), Some(&retry));

        let mut completed = HashSet::new();
        while let Some(op) = ready.pop_front() {
            assert!(completed.insert(op.object_id));
            vfs.cached_store().complete_upload(&op);
            worker.fill_pending_upload_window(&mut ready, &mut delayed, active, window);
            assert!(
                UploadLifecycleWorker::queued_upload_count(&ready, &delayed) + active <= window
            );
        }
        assert_eq!(completed.len(), 129);
        assert_eq!(vfs.cached_store().pending_upload_count(), 0);
        assert_eq!(delayed[&u64::MAX].front(), Some(&retry));
    }

    #[test]
    fn upload_worker_refills_after_task_completion_with_retries_and_deletions() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "paged-worker-retry-delete");
        for object_id in 1..=129 {
            let ino = if object_id % 3 == 0 { 7_001 } else { 7_002 };
            vfs.cached_store().submit_upload(ino, 0, object_id, 1);
        }
        let mut retry = vfs
            .cached_store()
            .claim_pending_uploads(1, Duration::ZERO, &HashSet::new())
            .pop()
            .expect("retry item");
        retry.retry_count = 2;
        retry.not_before_unix_ms = now_unix_millis().saturating_add(100);
        assert!(vfs.cached_store().requeue_upload(retry));
        vfs.mark_inode_deleted_for_uploads(7_001);
        let channels = vfs
            .startup
            .claim_channels_for_start()
            .expect("claim startup channels")
            .expect("unstarted channels");
        drop(channels.prefetch_rx);
        rt.block_on(async {
            let worker =
                tokio::spawn(UploadLifecycleWorker::new(vfs.clone()).run(channels.upload_rx));
            // Missing inode 7002 is canceled by an active task; 7001 is canceled before dispatch.
            assert!(vfs.wait_for_uploads_idle(Duration::from_secs(5)).await);
            vfs.request_uploader_shutdown();
            tokio::time::timeout(Duration::from_secs(2), worker)
                .await
                .expect("worker should stop")
                .expect("worker should not panic");
        });
        assert_eq!(vfs.cached_store().pending_upload_count(), 0);
    }

    #[tokio::test]
    async fn process_upload_marks_fragmented_overlay_object_uploaded_before_local_cleanup() {
        let (processor, coordinator, local_payloads, meta, _remote, _shutdown, policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));

        let outcome = processor.process_upload(op).await;

        assert_eq!(outcome, UploadOutcome::Completed);
        assert_eq!(
            meta.uploaded_overlay_objects.lock().as_slice(),
            &[(11, 3, 77)],
            "fragmented overlay upload should persist progress against the referenced object id"
        );
        assert_eq!(
            meta.presence_checks.load(Ordering::Relaxed),
            1,
            "only the pre-PUT check scans the overlay; the completion mark reports presence itself"
        );
        assert!(
            meta.pending_deletions.lock().is_empty(),
            "still-referenced fragmented objects must remain live"
        );
        assert_eq!(coordinator.completed.lock().as_slice(), &[77]);
        assert_eq!(local_payloads.uploaded.lock().as_slice(), &[77]);
        assert_eq!(local_payloads.upload_hot_removed.lock().as_slice(), &[77]);
        assert!(
            local_payloads.upload_stage_removed.lock().is_empty(),
            "fragmented publish-ready upload stage must remain until epoch publication"
        );
        assert!(
            local_payloads.removed.lock().is_empty(),
            "current fragmented overlay object should stay in the local backend"
        );
        assert_eq!(policy.refreshed.lock().as_slice(), &[11]);
    }

    #[tokio::test]
    async fn process_upload_counts_stale_discovered_after_remote_put() {
        let (processor, coordinator, local_payloads, meta, remote, shutdown, policy) =
            processor_fixture();
        let op = PendingUpload {
            retry_count: 1,
            ..make_pending_upload()
        };
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));
        local_payloads.upload_reads.lock().insert(
            op.object_id,
            Some(Bytes::from_static(b"remote stale payload")),
        );
        *remote.remove_overlay_after_upload.lock() = Some((meta.clone(), op.ino, op.object_id));

        let outcome = processor.process_upload(op).await;

        assert_eq!(outcome, UploadOutcome::Completed);
        assert_eq!(coordinator.completed.lock().as_slice(), &[77]);
        assert_eq!(meta.pending_deletions.lock().as_slice(), &[77]);
        assert_eq!(local_payloads.removed.lock().as_slice(), &[77]);
        assert!(local_payloads.uploaded.lock().is_empty());
        assert!(policy.quarantines.lock().is_empty());
        assert_eq!(
            shutdown.canceled_stale.load(Ordering::Relaxed),
            1,
            "stale objects discovered only after PUT must be counted as stale remote traffic"
        );
        assert_eq!(shutdown.canceled_stale_after_put.load(Ordering::Relaxed), 1);
        assert_eq!(
            shutdown
                .canceled_stale_after_put_bytes
                .load(Ordering::Relaxed),
            "remote stale payload".len() as u64
        );
    }

    #[tokio::test]
    async fn process_upload_recovers_post_put_stale_after_transient_metadata_gap() {
        let (processor, coordinator, local_payloads, meta, remote, shutdown, policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));
        local_payloads
            .upload_reads
            .lock()
            .insert(op.object_id, Some(Bytes::from_static(b"transient")));
        *remote.remove_overlay_after_upload.lock() = Some((meta.clone(), op.ino, op.object_id));
        *meta.reattach_epoch_sequence.lock() = vec![None, Some(op.content_epoch + 1)];

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Completed);
        assert_eq!(coordinator.completed.lock().as_slice(), &[op.object_id]);
        assert!(meta.pending_deletions.lock().is_empty());
        assert!(local_payloads.removed.lock().is_empty());
        assert_eq!(local_payloads.uploaded.lock().as_slice(), &[op.object_id]);
        assert_eq!(
            policy.finalized_upload_epochs.lock().as_slice(),
            &[(op.ino, op.content_epoch + 1)]
        );
        assert_eq!(meta.reattached_uploads.lock().len(), 2);
        assert_eq!(shutdown.requeues.load(Ordering::Relaxed), 0);
        assert!(coordinator.requeued.lock().is_empty());
        assert_eq!(shutdown.canceled_stale.load(Ordering::Relaxed), 0);
        assert_eq!(shutdown.canceled_stale_after_put.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn process_upload_rebases_post_put_stale_object_when_latest_range_is_hole() {
        let (processor, coordinator, local_payloads, meta, remote, shutdown, policy) =
            processor_fixture();
        let op = PendingUpload {
            offset: 1024,
            file_mapping: Some(ObjectFileMapping::whole(1024, b"hello".len() as u64)),
            ..make_pending_upload()
        };
        let rebased_epoch = op.content_epoch + 1;
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));
        local_payloads.upload_reads.lock().insert(
            op.object_id,
            Some(Bytes::from_static(b"rebased stale payload")),
        );
        *meta.reattach_epoch.lock() = Some(rebased_epoch);
        *remote.remove_overlay_after_upload.lock() = Some((meta.clone(), op.ino, op.object_id));

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Completed);
        assert_eq!(coordinator.completed.lock().as_slice(), &[77]);
        assert_eq!(
            meta.reattached_uploads.lock().as_slice(),
            &[(
                op.ino,
                op.content_epoch,
                op.object_id,
                op.file_mapping.unwrap(),
                4096
            )],
            "post-PUT stale payloads should be offered for same/newer-epoch rebase before deletion"
        );
        assert!(
            meta.pending_deletions.lock().is_empty(),
            "rebased payload must not be queued for deletion"
        );
        assert_eq!(local_payloads.uploaded.lock().as_slice(), &[77]);
        assert!(
            local_payloads.removed.lock().is_empty(),
            "rebased payload must remain available locally"
        );
        assert_eq!(shutdown.canceled_stale_after_put.load(Ordering::Relaxed), 0);
        assert_eq!(
            *policy.finalized_upload_epochs.lock(),
            vec![(op.ino, rebased_epoch)]
        );
    }

    #[tokio::test]
    async fn process_upload_rebases_remote_visible_retry_with_cached_payload_len() {
        let (processor, coordinator, local_payloads, meta, remote, shutdown, policy) =
            processor_fixture();
        let payload = Bytes::from_static(b"already uploaded retry payload");
        let op = PendingUpload {
            offset: 1024,
            file_mapping: Some(ObjectFileMapping::whole(1024, payload.len() as u64)),
            payload_len: payload.len() as u64,
            retry_count: 1,
            ..make_pending_upload()
        };
        let rebased_epoch = op.content_epoch + 1;
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));
        local_payloads
            .upload_reads
            .lock()
            .insert(op.object_id, Some(payload.clone()));
        *remote.visibility.lock() = RemoteVisibility::Visible;
        *remote.remove_overlay_after_visibility.lock() = Some((meta.clone(), op.ino, op.object_id));
        *meta.reattach_epoch.lock() = Some(rebased_epoch);

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Completed);
        assert_eq!(coordinator.completed.lock().as_slice(), &[op.object_id]);
        assert_eq!(
            meta.reattached_uploads.lock().as_slice(),
            &[(
                op.ino,
                op.content_epoch,
                op.object_id,
                op.file_mapping.unwrap(),
                4096
            )],
            "remote-visible retry must use the queued payload geometry for stale reattach"
        );
        assert!(
            meta.pending_deletions.lock().is_empty(),
            "rebased remote-visible retry payload must not be orphaned"
        );
        assert_eq!(local_payloads.uploaded.lock().as_slice(), &[op.object_id]);
        assert!(local_payloads.removed.lock().is_empty());
        assert_eq!(shutdown.canceled_stale_after_put.load(Ordering::Relaxed), 0);
        assert_eq!(
            policy.finalized_upload_epochs.lock().as_slice(),
            &[(op.ino, rebased_epoch)]
        );
    }

    #[tokio::test]
    async fn process_upload_rebases_remote_visible_retry_after_local_payload_eviction() {
        let (processor, coordinator, local_payloads, meta, remote, shutdown, policy) =
            processor_fixture();
        let op = PendingUpload {
            offset: 1_048_569,
            file_mapping: Some(ObjectFileMapping::whole(0, 1_048_831)),
            payload_len: 1_048_831,
            retry_count: 1,
            ..make_pending_upload()
        };
        let rebased_epoch = op.content_epoch + 1;
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));
        local_payloads
            .upload_reads
            .lock()
            .insert(op.object_id, None);
        *remote.visibility.lock() = RemoteVisibility::Visible;
        *remote.remove_overlay_after_visibility.lock() = Some((meta.clone(), op.ino, op.object_id));
        *meta.reattach_epoch.lock() = Some(rebased_epoch);

        let outcome = processor.process_upload(op.clone()).await;

        assert_eq!(outcome, UploadOutcome::Completed);
        assert_eq!(
            meta.reattached_uploads.lock().as_slice(),
            &[(
                op.ino,
                op.content_epoch,
                op.object_id,
                op.file_mapping.unwrap(),
                4096
            )],
            "remote-visible retry must not depend on rereading an evicted local payload"
        );
        assert!(
            meta.pending_deletions.lock().is_empty(),
            "remote-visible payload with queued geometry must not be orphaned"
        );
        assert_eq!(local_payloads.uploaded.lock().as_slice(), &[op.object_id]);
        assert!(local_payloads.removed.lock().is_empty());
        assert_eq!(shutdown.canceled_stale_after_put.load(Ordering::Relaxed), 0);
        assert_eq!(
            policy.finalized_upload_epochs.lock().as_slice(),
            &[(op.ino, rebased_epoch)]
        );
    }

    #[tokio::test]
    async fn process_upload_reconciles_post_put_stale_object_retained_by_new_epoch() {
        let (processor, coordinator, local_payloads, meta, remote, shutdown, policy) =
            processor_fixture();
        let op = make_pending_upload();
        let retained_epoch = op.content_epoch + 1;
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));
        meta.overlay_objects
            .lock()
            .insert(op.ino, HashSet::from([op.object_id]));
        local_payloads
            .upload_reads
            .lock()
            .insert(op.object_id, Some(Bytes::from_static(b"retained payload")));
        *remote.advance_epoch_after_upload.lock() = Some((meta.clone(), op.ino, retained_epoch));

        let outcome = processor.process_upload(op).await;

        assert_eq!(outcome, UploadOutcome::Completed);
        assert_eq!(coordinator.completed.lock().as_slice(), &[77]);
        assert_eq!(
            meta.uploaded_overlay_objects.lock().as_slice(),
            &[(11, retained_epoch, 77)],
            "a successful PUT for a retained object must satisfy the current epoch"
        );
        assert!(
            meta.pending_deletions.lock().is_empty(),
            "retained current-epoch payloads must not be scheduled for deletion"
        );
        assert_eq!(local_payloads.uploaded.lock().as_slice(), &[77]);
        assert!(
            local_payloads.removed.lock().is_empty(),
            "retained current-epoch payloads must remain in the local backend"
        );
        assert_eq!(shutdown.canceled_stale_after_put.load(Ordering::Relaxed), 0);
        assert_eq!(
            *policy.finalized_upload_epochs.lock(),
            vec![(11, retained_epoch)]
        );
    }

    #[tokio::test]
    async fn process_upload_cancels_stale_fragmented_overlay_without_quarantine() {
        let (processor, coordinator, local_payloads, meta, _remote, shutdown, policy) =
            processor_fixture();
        let op = make_pending_upload();
        coordinator.pending_inodes.lock().insert(op.ino);
        meta.attrs
            .lock()
            .insert(op.ino, Some(make_attr(op.ino, op.content_epoch)));

        let outcome = processor.process_upload(op).await;

        assert_eq!(outcome, UploadOutcome::CancelledStale);
        assert_eq!(coordinator.cancelled.lock().as_slice(), &[77]);
        assert_eq!(local_payloads.removed.lock().as_slice(), &[77]);
        assert!(
            policy.quarantines.lock().is_empty(),
            "stale fragmented uploads should cancel cleanly instead of quarantining the inode"
        );
        assert_eq!(shutdown.canceled_stale.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn delayed_retry_ops_wait_until_due_before_dispatch() {
        let mut ready = ReadyUploads::default();
        let mut delayed = DelayedUploads::default();
        let mut op = make_pending_upload();
        op.not_before_unix_ms = now_unix_millis().saturating_add(20);

        UploadLifecycleWorker::enqueue_pending_upload(
            &mut ready,
            &mut delayed,
            op.clone(),
            Duration::ZERO,
        );
        UploadLifecycleWorker::promote_ready_uploads(&mut ready, &mut delayed);

        assert!(ready.is_empty());
        assert_eq!(delayed.len(), 1);

        tokio::time::sleep(Duration::from_millis(25)).await;
        UploadLifecycleWorker::promote_ready_uploads(&mut ready, &mut delayed);

        let Some(ready_op) = ready.pop_front() else {
            panic!("expected delayed upload to become dispatchable");
        };
        assert_eq!(ready_op.object_id, op.object_id);
        assert!(delayed.is_empty());
    }

    #[tokio::test]
    async fn initial_upload_delay_is_queued_without_occupying_a_worker() {
        let mut ready = ReadyUploads::default();
        let mut delayed = DelayedUploads::default();
        let mut op = make_pending_upload();
        op.created_unix_ms = now_unix_millis();

        UploadLifecycleWorker::enqueue_pending_upload(
            &mut ready,
            &mut delayed,
            op,
            Duration::from_millis(20),
        );

        assert!(ready.is_empty());
        assert_eq!(delayed.len(), 1);
    }

    #[test]
    fn worker_queues_drop_deleted_pending_uploads_before_dispatch() {
        let mut ready = ReadyUploads::default();
        let mut delayed = DelayedUploads::default();
        let mut ready_deleted = make_pending_upload();
        ready_deleted.object_id = 101;
        let mut delayed_deleted = make_pending_upload();
        delayed_deleted.object_id = 102;
        delayed_deleted.not_before_unix_ms = now_unix_millis().saturating_add(60_000);
        let mut retained = make_pending_upload();
        retained.ino = ready_deleted.ino + 1;
        retained.object_id = 201;

        UploadLifecycleWorker::enqueue_pending_upload(
            &mut ready,
            &mut delayed,
            ready_deleted,
            Duration::ZERO,
        );
        UploadLifecycleWorker::enqueue_pending_upload(
            &mut ready,
            &mut delayed,
            delayed_deleted,
            Duration::ZERO,
        );
        UploadLifecycleWorker::enqueue_pending_upload(
            &mut ready,
            &mut delayed,
            retained.clone(),
            Duration::ZERO,
        );

        let removed = UploadLifecycleWorker::remove_deleted_uploads_from_queues(
            &mut ready,
            &mut delayed,
            &HashSet::from([make_pending_upload().ino]),
            &mut DeletionSweepWork::default(),
        );

        let mut removed_ids: Vec<_> = removed.into_iter().map(|op| op.object_id).collect();
        removed_ids.sort_unstable();
        assert_eq!(
            removed_ids,
            vec![101, 102],
            "deleted inode uploads must leave ready and delayed queues before dispatch"
        );

        let Some(retained_op) = ready.pop_front() else {
            panic!("non-deleted inode upload should remain ready");
        };
        assert_eq!(retained_op.object_id, retained.object_id);
        assert!(ready.is_empty());
        assert!(delayed.is_empty());
    }

    #[test]
    fn deletion_sweep_skips_unchanged_ready_only_dispatch_burst() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "deletion-sweep-ready-burst");
        let worker = UploadLifecycleWorker::new(vfs.clone());
        let mut ready = ReadyUploads::default();
        let mut delayed = DelayedUploads::default();
        let mut swept_count = 0;
        let mut work = DeletionSweepWork::default();
        let valid_ino = make_pending_upload().ino;
        for ino in 50_000..50_128 {
            vfs.state.upload.deleted_inodes.lock().insert(ino);
        }
        for object_id in 1..=128 {
            let mut op = make_pending_upload();
            op.object_id = object_id;
            op.ino = valid_ino;
            ready.push_back(op);
        }
        worker.drop_deleted_queued_uploads(&mut ready, &mut delayed, &mut swept_count, &mut work);
        assert_eq!(work.tombstones_copied, 128);
        work = DeletionSweepWork::default();

        for _ in 0..128 {
            worker.drop_deleted_queued_uploads(
                &mut ready,
                &mut delayed,
                &mut swept_count,
                &mut work,
            );
            assert!(ready.pop_front().is_some());
        }

        assert_eq!(work.tombstones_copied, 0);
        assert_eq!(work.delayed_ops_inspected, 0);
        assert!(ready.is_empty());
        assert!(delayed.is_empty());
        assert_eq!(vfs.state.upload.deleted_inodes.lock().len(), 128);
    }

    #[test]
    fn deletion_sweep_skips_unchanged_delayed_retry_burst_and_visits_later_tombstone() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "deletion-sweep-delayed-burst");
        let worker = UploadLifecycleWorker::new(vfs.clone());
        let mut ready = ReadyUploads::default();
        let mut delayed = DelayedUploads::default();
        let delayed_ino = make_pending_upload().ino + 1;
        for object_id in 1..=128 {
            let mut op = make_pending_upload();
            op.object_id = object_id;
            op.ino = delayed_ino;
            op.not_before_unix_ms = now_unix_millis()
                .saturating_add(60_000)
                .saturating_add(object_id);
            op.retry_count = 1;
            delayed
                .entry(op.not_before_unix_ms)
                .or_default()
                .push_back(op);
        }
        let mut swept_count = 0;
        let mut work = DeletionSweepWork::default();
        let valid_ino = make_pending_upload().ino + 2;
        for ino in 50_000..50_128 {
            vfs.state.upload.deleted_inodes.lock().insert(ino);
        }
        for object_id in 201..=328 {
            let mut op = make_pending_upload();
            op.object_id = object_id;
            op.ino = valid_ino;
            ready.push_back(op);
        }
        worker.drop_deleted_queued_uploads(&mut ready, &mut delayed, &mut swept_count, &mut work);
        assert_eq!(work.tombstones_copied, 128);
        assert_eq!(work.delayed_ops_inspected, 128);
        work = DeletionSweepWork::default();

        for _ in 0..128 {
            worker.drop_deleted_queued_uploads(
                &mut ready,
                &mut delayed,
                &mut swept_count,
                &mut work,
            );
            assert!(ready.pop_front().is_some());
        }
        assert_eq!(work.tombstones_copied, 0);
        assert_eq!(work.delayed_ops_inspected, 0);
        assert_eq!(delayed.len(), 128);

        vfs.state.upload.deleted_inodes.lock().insert(delayed_ino);
        worker.drop_deleted_queued_uploads(&mut ready, &mut delayed, &mut swept_count, &mut work);
        assert_eq!(work.tombstones_copied, 129);
        assert_eq!(work.delayed_ops_inspected, 128);
        assert!(delayed.is_empty());
    }

    #[test]
    fn late_deleted_upload_is_cancelled_before_queue_admission() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "late-deleted-upload");
        let worker = UploadLifecycleWorker::new(vfs.clone());
        let mut ready = ReadyUploads::default();
        let mut delayed = DelayedUploads::default();
        let mut deleted_op = make_pending_upload();
        let deleted_ino = deleted_op.ino;
        vfs.state.upload.deleted_inodes.lock().insert(deleted_ino);
        let mut swept_count = 0;
        let mut work = DeletionSweepWork::default();
        worker.drop_deleted_queued_uploads(&mut ready, &mut delayed, &mut swept_count, &mut work);
        vfs.maybe_clear_deleted_inode_marker(deleted_ino);
        deleted_op.not_before_unix_ms = now_unix_millis().saturating_add(60_000);

        worker.enqueue_or_cancel_deleted_pending_upload(&mut ready, &mut delayed, deleted_op);
        worker.drop_deleted_queued_uploads(&mut ready, &mut delayed, &mut swept_count, &mut work);

        assert!(ready.is_empty());
        assert!(delayed.is_empty());
        assert_eq!(
            vfs.state
                .upload
                .upload_canceled_deleted
                .load(Ordering::Relaxed),
            1
        );
        assert!(
            vfs.state
                .upload
                .deleted_inodes
                .lock()
                .contains(&deleted_ino)
        );
    }

    #[test]
    fn foreground_upload_reread_slot_cost_uses_adaptive_foreground_cost() {
        assert_eq!(foreground_upload_reread_slot_cost(false, 8, 32), 1);
        assert_eq!(foreground_upload_reread_slot_cost(true, 3, 8), 3);
        assert_eq!(
            foreground_upload_reread_slot_cost(true, 64, 8),
            8,
            "adaptive foreground cost must stay bounded by available upload I/O slots"
        );
        assert_eq!(foreground_upload_reread_slot_cost(true, 0, 8), 1);
    }

    #[test]
    fn foreground_upload_reread_pacing_delay_tracks_payload_size() {
        assert_eq!(
            foreground_upload_reread_pacing_delay(false, 4096),
            Duration::ZERO
        );
        assert_eq!(
            foreground_upload_reread_pacing_delay(true, 0),
            Duration::ZERO
        );
        assert_eq!(
            foreground_upload_reread_pacing_delay(true, 1024usize * 1024 * 1024),
            Duration::from_secs(1)
        );
        assert_eq!(
            foreground_upload_reread_pacing_delay(true, 4usize * 1024 * 1024),
            Duration::from_nanos(3_906_250)
        );
    }

    #[test]
    fn ready_uploads_remove_deleted_inodes_preserves_rotation() {
        let mut ready = ReadyUploads::default();
        for (ino, object_id) in [(10, 101), (10, 102), (20, 201), (20, 202), (30, 301)] {
            let mut op = make_pending_upload();
            op.ino = ino;
            op.object_id = object_id;
            ready.push_back(op);
        }
        assert_eq!(
            ready.pop_front().expect("first ready upload").object_id,
            101
        );
        let mut deleted: HashSet<_> = (50_000..50_128).collect();
        assert!(ready.remove_inodes(&deleted).is_empty());
        deleted.insert(20);

        let removed = ready.remove_inodes(&deleted);

        assert_eq!(
            removed
                .into_iter()
                .map(|op| op.object_id)
                .collect::<Vec<_>>(),
            vec![201, 202]
        );
        assert!(!ready.ready_set.contains(&20));
        assert!(!ready.per_inode.contains_key(&20));
        assert_eq!(
            ready.pop_front().expect("next surviving inode").object_id,
            301
        );
        assert_eq!(
            ready
                .pop_front()
                .expect("rotated surviving inode")
                .object_id,
            102
        );
        assert!(ready.pop_front().is_none());
        assert!(ready.ready_set.is_empty());
        assert!(ready.is_empty());
    }

    #[test]
    fn ready_uploads_rotate_across_inodes() {
        let mut ready = ReadyUploads::default();
        for (ino, object_id) in [(10, 101), (10, 102), (20, 201), (20, 202), (30, 301)] {
            ready.push_back(PendingUpload {
                ino,
                offset: 0,
                file_mapping: None,
                object_id,
                payload_len: 0,
                content_epoch: 1,
                created_unix_ms: object_id,
                not_before_unix_ms: 0,
                retry_count: 0,
            });
        }

        let mut order = Vec::new();
        while let Some(op) = ready.pop_front() {
            order.push(op.object_id);
        }

        assert_eq!(
            order,
            vec![101, 201, 301, 102, 202],
            "ready queue should rotate across inodes instead of letting one inode monopolize dispatch"
        );
    }

    #[tokio::test]
    async fn restart_mid_upload_queue_keeps_plaintext_locally_and_uses_current_policy_on_requeue() {
        use crate::AimdConfig;
        use crate::upload::UploadScheduler;
        use crate::vfs::VfsConfig;
        use opendal::{Operator, services::Memory};
        use studiofs_cache::{
            CachedStore, CachedStoreConfig,
            open_local_payload_backend_with_budget_sync_and_write_mode,
        };
        use studiofs_data::compression::decode_object_with_checksum;
        use studiofs_data::envelope::{
            DEFAULT_SFEC_FRAME_SIZE, SMALL_SFEC_FRAME_SIZE, SfecEnvelope,
        };
        use studiofs_data::object::{ObjectHeader, VERSION, VERSION_V3};
        use studiofs_data::store::{DataError, DataStore, DataStoreConfig, DataStoreCryptoConfig};
        use studiofs_meta::trash::{CompressionPolicy, MetaVolumeSettings};
        use studiofs_meta::{EncryptionConfig, RedbMetaEngine};

        let tmp = studiofs_test_support::workspace_target_tempdir("upload-queue-restart-");
        let cache_dir = tmp.path().join("cache");
        let meta_path = tmp.path().join("meta.redb");
        let volume_uuid = "restart-compression-test-uuid";
        let raw_op = Operator::new(Memory::default()).unwrap();
        let data_config = DataStoreConfig {
            endpoint: "memory://".into(),
            bucket: "unit-test".into(),
            access_key: "access".into(),
            secret_key: "secret".into(),
            rotating_credentials: None,
            region: "us-east-1".into(),
            volume_name: "unit-volume".into(),
            data_prefix: "unit-volume/objects/".into(),
            volume_uuid: volume_uuid.into(),
            crypto: DataStoreCryptoConfig::from(EncryptionConfig::new([0x66; 32])),
        };

        let payload_first =
            Bytes::from(b"first-queued-compressible-block-0123456789\n".repeat(4096));
        let payload_second =
            Bytes::from(b"second-queued-compressible-block-abcdefghij\n".repeat(4096));

        // Phase 1: enqueue two fragments while compression policy is `off`, upload only the first.
        {
            let meta = Arc::new(RedbMetaEngine::open(&meta_path).unwrap());
            let opened = open_local_payload_backend_with_budget_sync_and_write_mode(
                &cache_dir,
                volume_uuid,
                64 * 1024 * 1024,
                studiofs_cache::LocalPayloadSyncMode::default(),
                studiofs_cache::LocalPayloadWriteMode::default(),
            )
            .unwrap();
            let (cached_store, _upload_rx) =
                CachedStore::open(CachedStoreConfig::new(&cache_dir), opened.backend).unwrap();

            cached_store.put(1001, &payload_first, false).unwrap();
            cached_store.put(1002, &payload_second, false).unwrap();
            cached_store.submit_uploads_batch(&[
                (
                    10,
                    0,
                    Some(ObjectFileMapping::whole(0, payload_first.len() as u64)),
                    1001,
                    1,
                    payload_first.len() as u64,
                ),
                (
                    10,
                    CLOUD_FRAGMENT_SIZE as u64,
                    Some(ObjectFileMapping::whole(0, payload_second.len() as u64)),
                    1002,
                    1,
                    payload_second.len() as u64,
                ),
            ]);

            // Local payload backend and upload stage must store plaintext uncompressed bytes.
            assert_eq!(
                cached_store.get_for_upload(1001).as_deref(),
                Some(payload_first.as_ref())
            );
            assert_eq!(
                cached_store.get_for_upload(1002).as_deref(),
                Some(payload_second.as_ref())
            );

            let meta_for_store = meta.clone();
            let store = Arc::new(
                DataStore::with_operator_for_test(&data_config, raw_op.clone())
                    .unwrap()
                    .with_compression_policy_reader(move || {
                        meta_for_store
                            .volume_settings()
                            .map(|s| s.compression)
                            .map_err(|err| DataError::Storage(err.to_string()))
                    }),
            );
            let scheduler =
                UploadScheduler::new(store, AimdConfig::upload_default(), &VfsConfig::default());

            let claimed = cached_store.claim_pending_uploads(1, Duration::ZERO, &HashSet::new());
            assert_eq!(claimed.len(), 1);
            let first_op = claimed[0].clone();
            assert_eq!(first_op.object_id, 1001);
            let first_key =
                format_object_fragment_keys(&data_config.data_prefix, first_op.object_id)[0]
                    .clone();
            let first_bytes = cached_store
                .get_for_upload(first_op.object_id)
                .expect("first plaintext payload");
            scheduler
                .put(&first_key, first_bytes, &CancellationToken::new())
                .await
                .unwrap();
            cached_store.complete_upload(&first_op);
            // Simulate crash/restart before object 1002 is processed.
        }

        // Phase 2: switch compression policy to zstd:3 and restart from persisted local state.
        {
            let meta = Arc::new(RedbMetaEngine::open(&meta_path).unwrap());
            meta.compare_and_set_compression(0, CompressionPolicy::zstd_default())
                .unwrap()
                .expect("CAS compression to zstd:3");

            let opened = open_local_payload_backend_with_budget_sync_and_write_mode(
                &cache_dir,
                volume_uuid,
                64 * 1024 * 1024,
                studiofs_cache::LocalPayloadSyncMode::default(),
                studiofs_cache::LocalPayloadWriteMode::default(),
            )
            .unwrap();
            let (cached_store, _upload_rx) =
                CachedStore::open(CachedStoreConfig::new(&cache_dir), opened.backend).unwrap();

            // Persisted local payload and upload stage must still hold plaintext uncompressed bytes
            // across restart, and startup requeue must upload under the current volume policy.
            assert_eq!(
                cached_store.get_for_upload(1002).as_deref(),
                Some(payload_second.as_ref())
            );
            assert_eq!(
                cached_store.get_staged_for_upload(1002).as_deref(),
                Some(payload_second.as_ref())
            );
            cached_store.submit_uploads_batch(&[(
                10,
                CLOUD_FRAGMENT_SIZE as u64,
                Some(ObjectFileMapping::whole(0, payload_second.len() as u64)),
                1002,
                1,
                payload_second.len() as u64,
            )]);
            let claimed = cached_store.claim_pending_uploads(4, Duration::ZERO, &HashSet::new());
            assert_eq!(claimed.len(), 1);
            let requeued_op = claimed[0].clone();
            assert_eq!(requeued_op.object_id, 1002);
            let local_bytes = cached_store
                .get_for_upload(requeued_op.object_id)
                .expect("plaintext payload must survive restart");
            assert_eq!(local_bytes, payload_second);

            let meta_for_store = meta.clone();
            let store = Arc::new(
                DataStore::with_operator_for_test(&data_config, raw_op.clone())
                    .unwrap()
                    .with_compression_policy_reader(move || {
                        meta_for_store
                            .volume_settings()
                            .map(|s| s.compression)
                            .map_err(|err| DataError::Storage(err.to_string()))
                    }),
            );
            let scheduler = UploadScheduler::new(
                store.clone(),
                AimdConfig::upload_default(),
                &VfsConfig::default(),
            );

            let second_key =
                format_object_fragment_keys(&data_config.data_prefix, requeued_op.object_id)[0]
                    .clone();
            scheduler
                .put(&second_key, local_bytes, &CancellationToken::new())
                .await
                .unwrap();
            cached_store.complete_upload(&requeued_op);

            // Verify object 1001 stayed STFS v2 (1 MiB SFEC) and requeued 1002 became STFS v3 (64 KiB SFEC).
            let first_key = format_object_fragment_keys(&data_config.data_prefix, 1001)[0].clone();
            let env_first =
                SfecEnvelope::parse(raw_op.read(&first_key).await.unwrap().to_bytes()).unwrap();
            let env_second =
                SfecEnvelope::parse(raw_op.read(&second_key).await.unwrap().to_bytes()).unwrap();
            assert_eq!(
                env_first.header().frame_size(),
                DEFAULT_SFEC_FRAME_SIZE as u32
            );
            assert_eq!(
                env_second.header().frame_size(),
                SMALL_SFEC_FRAME_SIZE as u32
            );

            let (stfs_first, _) = store
                .get_payload_by_key_with_stats(&first_key)
                .await
                .unwrap();
            let (stfs_second, _) = store
                .get_payload_by_key_with_stats(&second_key)
                .await
                .unwrap();
            assert_eq!(
                ObjectHeader::from_bytes(&stfs_first.slice(..ObjectHeader::SIZE).to_bytes())
                    .unwrap()
                    .version,
                VERSION
            );
            assert_eq!(
                ObjectHeader::from_bytes(&stfs_second.slice(..ObjectHeader::SIZE).to_bytes())
                    .unwrap()
                    .version,
                VERSION_V3
            );
            assert_eq!(
                decode_object_with_checksum(stfs_first).await.unwrap().0,
                payload_first
            );
            assert_eq!(
                decode_object_with_checksum(stfs_second).await.unwrap().0,
                payload_second
            );
        }
    }
}
