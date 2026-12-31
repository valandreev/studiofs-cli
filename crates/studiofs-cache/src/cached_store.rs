//! Cached-store runtime for the production Local-First data path.
//!
//! This module owns the active local cache backend, pending writeback queue,
//! object pinning, and cache-pipeline diagnostics used by the mount runtime.

use bytes::{Bytes, BytesMut};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use std::time::Instant;
use tokio::sync::mpsc;
use tracing::warn;

use crate::local::{
    LocalPayloadBackend, LocalPayloadBackendError, LocalPayloadLifecycleState,
    LocalPayloadObjectStats, LocalPayloadPut, LocalPayloadStorageStats, PayloadCleanup,
};
use crate::metrics::{CachePipelineMetrics, CachePipelineMetricsSnapshot};
use crate::runtime::{LocalPayloadLayout, PAYLOAD_MUTATION_STRIPES};
use crate::upload_queue::{
    ObjectFileMapping, PendingUpload, UploadQueue, UploadSubmitOutcome, now_unix_ms,
};
use crate::upload_stage::{UploadStageStore, UploadStageStoreError};

/// Stable identifier for cached payload objects.
pub type ObjectId = u64;
/// Upload submission: inode, first file offset, contiguous origin, object ID, epoch, payload length.
pub type UploadOp = (u64, u64, Option<ObjectFileMapping>, ObjectId, u64, u64);

const DEFAULT_WRITER_MAX_BUFFER_BYTES: usize = 64 * 1024 * 1024;
const MIN_WRITER_PAGE_ALLOCATION: usize = 64 * 1024;

#[derive(Debug, Clone)]
/// Configuration for opening a [`CachedStore`].
pub struct CachedStoreConfig {
    /// Root directory for on-disk cache state.
    pub cache_dir: PathBuf,
    /// In-memory budget (bytes) for the hot-upload buffer. `0` disables it.
    pub upload_hot_bytes: usize,
}

#[derive(Debug, Clone)]
/// Parameters for constructing a [`CachedStoreWriterSlice`].
pub struct CachedStoreWriterConfig {
    /// Inode number associated with the write stream.
    pub ino: u64,
    /// Absolute offset (bytes) of the first byte represented by this slice.
    pub base_offset: u64,
    /// Initial object id to assign to the first staged block.
    pub first_object_id: ObjectId,
    /// Content epoch used to route/validate uploads for this write stream.
    pub content_epoch: u64,
    /// Block size (bytes) to stage at a time.
    pub block_size: usize,
    /// Writer page size (bytes) used for internal buffering/alignment.
    pub page_size: usize,
    /// Optional dirty-byte threshold for throttling signals.
    pub dirty_byte_limit: Option<usize>,
    /// Hard cap (bytes) on each write's logical end offset relative to the
    /// writer's active start, rounded up to `page_size`.
    /// Sparse gaps and page-alignment padding count toward this limit.
    /// `None` uses a 64 MiB default. Writes exceeding the cap return
    /// [`CachedStoreWriterError::BufferLimitExceeded`] with the rounded
    /// requested size and limit before recording bytes from that write.
    pub max_buffer_bytes: Option<usize>,
    /// Whether to enqueue uploads as blocks are staged.
    pub submit_upload: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Summary of the effects of a single write call.
pub struct WriterWriteResult {
    /// Bytes accepted from the caller.
    pub accepted_bytes: usize,
    /// Total dirty bytes retained in the writer after the write.
    pub dirty_bytes: usize,
    /// Whether the writer considers itself over the configured dirty limit.
    pub throttled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// Metadata describing a staged block persisted to the local cache.
pub struct StagedSlice {
    /// Inode number associated with the staged block.
    pub ino: u64,
    /// Absolute start offset (bytes) for this block.
    pub offset: u64,
    /// Object id assigned to the staged payload.
    pub object_id: ObjectId,
    /// Payload length (bytes).
    pub len: usize,
    /// Content epoch associated with this staged write.
    pub content_epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// A staged block along with its detached payload bytes.
pub struct DetachedStagedSlice {
    /// Staged block metadata.
    pub staged: StagedSlice,
    /// Payload bytes for the staged block.
    pub payload: Bytes,
    /// Whether the staged block should be submitted to the upload queue.
    pub submit_upload: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// Snapshot of writer counters maintained by the cached-store pipeline.
pub struct CachedStoreWriterCountersSnapshot {
    /// Writer-owned bytes retained by the cached-store slice writer, including
    /// zero-filled sparse gaps that will be staged locally.
    pub dirty_bytes: u64,
    /// Total bytes staged into the local cache backend.
    pub staged_bytes: u64,
    /// Writer-staged bytes currently attributed to accepted pending uploads.
    pub pending_upload_bytes: u64,
    /// Total number of slices staged.
    pub staged_slices: u64,
    /// Total number of staging latency observations recorded.
    pub staging_latency_observations: u64,
    /// Total number of throttle events recorded.
    pub throttle_events: u64,
}

#[derive(Debug, Default)]
struct CachedStoreWriterCounters {
    dirty_growth_bytes: AtomicU64,
    dirty_bytes: AtomicU64,
    staged_bytes: AtomicU64,
    pending_upload_bytes: AtomicU64,
    staged_slices: AtomicU64,
    staging_latency_observations: AtomicU64,
    throttle_events: AtomicU64,
}

impl CachedStoreWriterCounters {
    fn snapshot(&self) -> CachedStoreWriterCountersSnapshot {
        CachedStoreWriterCountersSnapshot {
            dirty_bytes: self.dirty_bytes.load(Ordering::Relaxed),
            staged_bytes: self.staged_bytes.load(Ordering::Relaxed),
            pending_upload_bytes: self.pending_upload_bytes.load(Ordering::Relaxed),
            staged_slices: self.staged_slices.load(Ordering::Relaxed),
            staging_latency_observations: self.staging_latency_observations.load(Ordering::Relaxed),
            throttle_events: self.throttle_events.load(Ordering::Relaxed),
        }
    }

    fn add_dirty_bytes(&self, bytes: usize) {
        self.dirty_growth_bytes
            .fetch_add(saturating_u64_from_usize(bytes), Ordering::Relaxed);
        self.dirty_bytes
            .fetch_add(saturating_u64_from_usize(bytes), Ordering::Relaxed);
    }

    fn subtract_dirty_bytes(&self, bytes: usize) {
        subtract_saturating(&self.dirty_bytes, saturating_u64_from_usize(bytes));
    }

    fn record_staged(&self, bytes: usize) {
        let bytes = saturating_u64_from_usize(bytes);
        self.staged_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.staged_slices.fetch_add(1, Ordering::Relaxed);
        self.staging_latency_observations
            .fetch_add(1, Ordering::Relaxed);
    }

    fn replace_pending_upload(&self, previous: u64, bytes: u64) {
        // One RMW keeps lock-free snapshots from seeing a subtract/add gap.
        let mut pending = self.pending_upload_bytes.load(Ordering::Relaxed);
        loop {
            let next = pending.saturating_sub(previous).saturating_add(bytes);
            match self.pending_upload_bytes.compare_exchange_weak(
                pending,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => pending = actual,
            }
        }
    }

    fn record_upload_terminal(&self, bytes: u64) {
        subtract_saturating(&self.pending_upload_bytes, bytes);
    }

    fn record_throttle(&self) {
        self.throttle_events.fetch_add(1, Ordering::Relaxed);
    }
}

fn saturating_u64_from_usize(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

fn subtract_saturating(value: &AtomicU64, amount: u64) {
    let mut current = value.load(Ordering::Relaxed);
    loop {
        let next = current.saturating_sub(amount);
        match value.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(actual) => current = actual,
        }
    }
}

#[derive(Debug, thiserror::Error)]
/// Errors produced by [`CachedStoreWriterSlice`].
pub enum CachedStoreWriterError {
    /// Invalid block/page geometry (must be greater than zero).
    #[error("writer page size and block size must be greater than zero")]
    InvalidPageGeometry,
    /// The requested write offset targets bytes already frozen.
    #[error("write offset {offset} targets bytes already frozen before {frozen_before}")]
    WriteBeforeFrozen {
        /// File offset (in bytes) where the write would begin.
        offset: u64,
        /// Smallest byte offset that is still writable.
        frozen_before: u64,
    },
    /// The requested offset could not be represented on this platform.
    #[error("writer offset is too large for this platform")]
    OffsetTooLarge,
    /// The writer's buffered bytes would exceed its configured limit.
    #[error("writer buffer limit exceeded: requested {requested} bytes, limit {limit} bytes")]
    BufferLimitExceeded {
        /// Requested buffer size in bytes for the current write operation.
        requested: usize,
        /// Configured hard limit in bytes for the writer buffer.
        limit: usize,
    },
    /// The local payload backend failed while staging an object.
    #[error("local payload backend failed while staging object {object_id}: {source}")]
    LocalPayload {
        /// Object id that failed to stage.
        object_id: ObjectId,
        /// Underlying local payload error.
        #[source]
        source: crate::local::LocalPayloadBackendError,
    },
    /// The upload stage store failed while staging an object.
    #[error("upload stage failed while staging object {object_id}: {source}")]
    UploadStage {
        /// Object id that failed to stage.
        object_id: ObjectId,
        /// Underlying upload-stage store error.
        #[source]
        source: UploadStageStoreError,
    },
}

/// In-memory writer for staging blocks into a [`CachedStore`].
pub struct CachedStoreWriterSlice {
    /// Cached-store backing instance for this writer.
    store: Arc<CachedStore>,
    /// Static writer configuration used for block sizing and buffering rules.
    config: CachedStoreWriterConfig,
    /// Offset of the first byte covered by currently active buffered pages.
    active_start: u64,
    /// Next object id that should be assigned to a staged block.
    next_object_id: ObjectId,
    /// A previous staging attempt by this writer failed to remove its own primary.
    pending_rollback: Option<ObjectId>,
    /// Timestamp when this writer slice was created.
    created_at: Instant,
    /// Buffered write pages pending staging or flushing.
    pages: VecDeque<WriterPage>,
    /// Current number of bytes buffered as dirty in this writer.
    dirty_len: usize,
}

enum WriterPage {
    Mutable(BytesMut),
    Owned(Bytes),
}

impl WriterPage {
    fn len(&self) -> usize {
        match self {
            Self::Mutable(page) => page.len(),
            Self::Owned(page) => page.len(),
        }
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[cfg(test)]
    fn capacity(&self) -> usize {
        match self {
            Self::Mutable(page) => page.capacity(),
            Self::Owned(page) => page.len(),
        }
    }

    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Mutable(page) => page.as_ref(),
            Self::Owned(page) => page.as_ref(),
        }
    }

    fn make_mut(&mut self, capacity: usize) -> &mut BytesMut {
        if let Self::Owned(page) = self {
            let mut mutable = BytesMut::with_capacity(capacity.max(page.len()));
            mutable.extend_from_slice(page.as_ref());
            *self = Self::Mutable(mutable);
        }
        match self {
            Self::Mutable(page) => page,
            Self::Owned(_) => unreachable!("owned page converted to mutable"),
        }
    }

    fn split_to_bytes(&mut self, len: usize) -> Bytes {
        match self {
            Self::Mutable(page) => page.split_to(len).freeze(),
            Self::Owned(page) => page.split_to(len),
        }
    }

    fn into_bytes(self) -> Bytes {
        match self {
            Self::Mutable(page) => page.freeze(),
            Self::Owned(page) => page,
        }
    }
}

impl CachedStoreConfig {
    /// Creates a new config rooted at `cache_dir` with hot-upload buffering disabled.
    pub fn new(cache_dir: impl Into<PathBuf>) -> Self {
        Self {
            cache_dir: cache_dir.into(),
            upload_hot_bytes: 0,
        }
    }

    /// Sets the hot-upload in-memory buffer budget (bytes).
    pub fn with_upload_hot_bytes(mut self, upload_hot_bytes: usize) -> Self {
        self.upload_hot_bytes = upload_hot_bytes;
        self
    }
}

#[derive(Debug, Default)]
struct PinnedState {
    objects: HashMap<ObjectId, usize>,
}

#[cfg(test)]
/// One-shot test hook; consumed on first activation.
struct UploadAccountingHook {
    entered: std::sync::mpsc::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

fn pin_stripe_index(id: ObjectId) -> usize {
    id as usize % PAYLOAD_MUTATION_STRIPES
}

impl PinnedState {
    fn insert(&mut self, object_id: ObjectId) -> bool {
        let count = self.objects.entry(object_id).or_default();
        let first_pin = *count == 0;
        *count = count.saturating_add(1);
        first_pin
    }

    fn insert_many(&mut self, object_ids: impl IntoIterator<Item = ObjectId>) -> Vec<ObjectId> {
        let mut first_pins = Vec::new();
        for object_id in object_ids {
            if self.insert(object_id) {
                first_pins.push(object_id);
            }
        }
        first_pins
    }

    fn contains(&self, object_id: ObjectId) -> bool {
        self.objects.contains_key(&object_id)
    }

    fn remove(&mut self, object_id: ObjectId) -> bool {
        let std::collections::hash_map::Entry::Occupied(mut entry) = self.objects.entry(object_id)
        else {
            return false;
        };
        let count = entry.get_mut();
        *count = count.saturating_sub(1);
        if *count == 0 {
            entry.remove();
            true
        } else {
            false
        }
    }
}

#[derive(Debug, Clone)]
struct UploadHotEntry {
    data: Bytes,
    generation: u64,
}

#[derive(Debug, Default)]
struct UploadHotState {
    budget_bytes: usize,
    total_bytes: usize,
    next_generation: u64,
    // Queue entries made stale by remove/replace and not yet skipped or compacted.
    stale_order_entries: usize,
    order: VecDeque<(ObjectId, u64)>,
    entries: HashMap<ObjectId, UploadHotEntry>,
}

impl UploadHotState {
    const MIN_STALE_COMPACT_ENTRIES: usize = 64;

    fn new(budget_bytes: usize) -> Self {
        Self {
            budget_bytes,
            ..Self::default()
        }
    }

    fn insert(&mut self, object_id: ObjectId, data: Bytes) {
        let len = data.len();
        if len == 0 || len > self.budget_bytes {
            self.remove(object_id);
            return;
        }
        self.next_generation = self.next_generation.saturating_add(1);
        let generation = self.next_generation;
        if let Some(previous) = self
            .entries
            .insert(object_id, UploadHotEntry { data, generation })
        {
            self.total_bytes = self.total_bytes.saturating_sub(previous.data.len());
            self.stale_order_entries = self.stale_order_entries.saturating_add(1);
        }
        self.total_bytes = self.total_bytes.saturating_add(len);
        self.order.push_back((object_id, generation));
        self.evict_over_budget();
        self.compact_stale_order_if_needed();
    }

    fn get(&self, object_id: ObjectId) -> Option<Bytes> {
        self.entries.get(&object_id).map(|entry| entry.data.clone())
    }

    fn remove(&mut self, object_id: ObjectId) {
        if let Some(previous) = self.entries.remove(&object_id) {
            self.total_bytes = self.total_bytes.saturating_sub(previous.data.len());
            self.stale_order_entries = self.stale_order_entries.saturating_add(1);
            self.compact_stale_order_if_needed();
        }
    }

    fn evict_over_budget(&mut self) {
        while self.total_bytes > self.budget_bytes {
            let Some((object_id, generation)) = self.order.pop_front() else {
                break;
            };
            let should_evict = self
                .entries
                .get(&object_id)
                .is_some_and(|entry| entry.generation == generation);
            if should_evict {
                if let Some(previous) = self.entries.remove(&object_id) {
                    self.total_bytes = self.total_bytes.saturating_sub(previous.data.len());
                }
            } else {
                self.stale_order_entries = self.stale_order_entries.saturating_sub(1);
            }
        }
    }

    fn compact_stale_order_if_needed(&mut self) {
        let compact_threshold = self
            .entries
            .len()
            .saturating_mul(2)
            .max(Self::MIN_STALE_COMPACT_ENTRIES);
        if self.stale_order_entries <= compact_threshold {
            return;
        }

        // Rare compaction trades a bounded latency spike for O(1) ordinary removes.
        self.order.retain(|(object_id, generation)| {
            self.entries
                .get(object_id)
                .is_some_and(|entry| entry.generation == *generation)
        });
        self.stale_order_entries = 0;
    }
}

#[derive(Default)]
struct RetiredUploads {
    objects: HashMap<u64, HashSet<ObjectId>>,
    // Inodes with a terminal upload since their last completed sweep.
    sweep_due: HashSet<u64>,
}

/// Cached payload store backing the local-first mount runtime.
pub struct CachedStore {
    /// Cache configuration used to build this runtime instance.
    config: CachedStoreConfig,
    /// Active local payload backend for cached object storage.
    local_payload_backend: Arc<dyn LocalPayloadBackend>,
    /// Upload staging layer for payloads awaiting remote publication.
    upload_stage_store: UploadStageStore,
    /// In-memory hot-upload cache state.
    upload_hot: Mutex<UploadHotState>,
    /// First/final pins hold only their matching stripe through the backend
    /// mutation-gate transition, so another owner cannot overtake them.
    pinned: [Mutex<PinnedState>; PAYLOAD_MUTATION_STRIPES],
    /// Queue that schedules staged uploads for worker dispatch.
    upload_queue: Arc<UploadQueue>,
    /// Writer-staged bytes attributed to accepted uploads by object id.
    // Serializes staged queue ownership and its byte accounting with terminal removal.
    // ponytail: global accounting lock; per-object accounting if queue contention is measured.
    pending_upload_bytes_by_object: Mutex<HashMap<ObjectId, u64>>,
    // Queue completion ends upload ownership, not the lifetime of the local payload.
    retired_uploads: Mutex<RetiredUploads>,
    #[cfg(test)]
    upload_accounting_hook: Mutex<Option<UploadAccountingHook>>,
    /// Atomic counters for writer staging and upload metrics.
    writer_counters: CachedStoreWriterCounters,
    /// Pipeline metrics exposed for diagnostics and observability.
    metrics: CachePipelineMetrics,
}

impl CachedStore {
    /// Opens the cached store and returns an upload receiver for new pending uploads.
    pub fn open(
        config: CachedStoreConfig,
        local_payload_backend: Arc<dyn LocalPayloadBackend>,
    ) -> io::Result<(Arc<Self>, mpsc::Receiver<()>)> {
        std::fs::create_dir_all(&config.cache_dir)?;
        let upload_hot_bytes = config.upload_hot_bytes;
        let upload_stage_store =
            UploadStageStore::open(LocalPayloadLayout::from_cache_root(&config.cache_dir))
                .map_err(io::Error::other)?;
        let (upload_queue, upload_rx) = UploadQueue::new(&config.cache_dir);
        let cached_store = Arc::new(Self {
            config,
            local_payload_backend,
            upload_stage_store,
            upload_hot: Mutex::new(UploadHotState::new(upload_hot_bytes)),
            pinned: std::array::from_fn(|_| Mutex::default()),
            upload_queue,
            pending_upload_bytes_by_object: Mutex::new(HashMap::new()),
            retired_uploads: Mutex::new(RetiredUploads::default()),
            #[cfg(test)]
            upload_accounting_hook: Mutex::new(None),
            writer_counters: CachedStoreWriterCounters::default(),
            metrics: CachePipelineMetrics::default(),
        });
        Ok((cached_store, upload_rx))
    }

    /// Creates a new writer slice for staging writes into this cache.
    pub fn open_writer_slice(
        self: &Arc<Self>,
        config: CachedStoreWriterConfig,
    ) -> CachedStoreWriterSlice {
        CachedStoreWriterSlice {
            active_start: config.base_offset,
            next_object_id: config.first_object_id,
            pending_rollback: None,
            created_at: Instant::now(),
            store: Arc::clone(self),
            config,
            pages: VecDeque::new(),
            dirty_len: 0,
        }
    }

    /// Cumulative positive growth of slice dirty lengths, including sparse gaps.
    pub fn writer_dirty_growth_bytes(&self) -> u64 {
        self.writer_counters
            .dirty_growth_bytes
            .load(Ordering::Relaxed)
    }

    /// Returns a point-in-time snapshot of writer counters.
    pub fn snapshot_writer_counters(&self) -> CachedStoreWriterCountersSnapshot {
        self.writer_counters.snapshot()
    }

    /// Returns the active local payload backend used by this cached store.
    pub fn local_payload_backend(&self) -> &Arc<dyn LocalPayloadBackend> {
        &self.local_payload_backend
    }

    /// Loads an object payload from the local payload backend.
    pub fn get(&self, object_id: ObjectId) -> Option<bytes::Bytes> {
        self.local_payload_backend.get(object_id)
    }

    /// Reads a subrange of an object payload into `out`.
    pub fn read_into(
        &self,
        object_id: ObjectId,
        data_offset: usize,
        out: &mut [u8],
    ) -> Option<usize> {
        self.local_payload_backend
            .read_into(object_id, data_offset, out)
    }

    /// Loads an object payload that is eligible for upload.
    pub fn get_for_upload(&self, object_id: ObjectId) -> Option<bytes::Bytes> {
        self.local_payload_backend.get_for_upload(object_id)
    }

    /// Loads an object payload from the upload stage store.
    pub fn get_staged_for_upload(&self, object_id: ObjectId) -> Option<bytes::Bytes> {
        self.upload_stage_store.get(object_id)
    }

    /// Returns whether an object is present in the upload stage store.
    pub fn has_staged_upload(&self, object_id: ObjectId) -> bool {
        self.upload_stage_store.contains(object_id)
    }

    /// Returns a cached copy of the object payload from the in-memory hot-upload buffer.
    pub fn get_hot_upload(&self, object_id: ObjectId) -> Option<Bytes> {
        self.upload_hot.lock().get(object_id)
    }

    /// Returns whether the local payload backend currently contains this object.
    pub fn contains(&self, object_id: ObjectId) -> bool {
        self.local_payload_backend.contains(object_id)
    }

    /// Advises the local payload backend that the object will be needed soon.
    pub fn advise_will_need(&self, object_id: ObjectId) {
        self.local_payload_backend.advise_will_need(object_id);
    }

    /// Stores an object payload in the local payload backend.
    pub fn put(
        &self,
        object_id: ObjectId,
        data: &[u8],
        evictable: bool,
    ) -> Result<(), crate::local::LocalPayloadBackendError> {
        self.local_payload_backend.put(object_id, data, evictable)
    }

    /// Stores an owned payload object in the local payload backend.
    pub fn put_owned(
        &self,
        put: LocalPayloadPut,
    ) -> Result<(), crate::local::LocalPayloadBackendError> {
        self.local_payload_backend.put_owned(put)
    }

    /// Stores a batch of owned payload objects in the local payload backend.
    pub fn put_batch(
        &self,
        entries: &[LocalPayloadPut],
    ) -> Result<(), crate::local::LocalPayloadBackendError> {
        self.local_payload_backend.put_batch(entries)
    }

    /// Flushes data durability for the local payload backend.
    pub fn sync_data(&self) -> Result<(), crate::local::LocalPayloadBackendError> {
        self.local_payload_backend.sync_data()
    }

    /// Performs pressure/eviction maintenance on the local payload backend.
    pub fn run_pressure_maintenance(&self) -> Result<(), crate::local::LocalPayloadBackendError> {
        self.local_payload_backend.run_pressure_maintenance()
    }

    /// Marks an object as currently uploading in the local payload backend.
    pub fn mark_uploading(
        &self,
        object_id: ObjectId,
    ) -> Result<(), crate::local::LocalPayloadBackendError> {
        self.local_payload_backend.mark_uploading(object_id)
    }

    /// Marks an object upload as failed in the local payload backend.
    pub fn mark_upload_failed(
        &self,
        object_id: ObjectId,
    ) -> Result<(), crate::local::LocalPayloadBackendError> {
        self.local_payload_backend.mark_upload_failed(object_id)
    }

    /// Marks an object as fully uploaded in the local payload backend.
    pub fn mark_uploaded(
        &self,
        object_id: ObjectId,
    ) -> Result<(), crate::local::LocalPayloadBackendError> {
        self.local_payload_backend.mark_uploaded(object_id)
    }

    /// Removes an object from the local payload backend.
    pub fn remove(
        &self,
        object_id: ObjectId,
    ) -> Result<(), crate::local::LocalPayloadBackendError> {
        self.local_payload_backend.remove(object_id)
    }

    /// Removes a batch of objects from the local payload backend.
    pub fn remove_batch(
        &self,
        object_ids: &[ObjectId],
    ) -> Result<(), crate::local::LocalPayloadBackendError> {
        self.local_payload_backend.remove_batch(object_ids)
    }

    /// Links a batch of staged payloads into the upload stage store.
    pub fn link_upload_stage_batch(
        &self,
        object_ids: &[ObjectId],
    ) -> Result<(), UploadStageStoreError> {
        self.upload_stage_store.link_payload_batch(object_ids)
    }

    /// Populates the in-memory hot-upload buffer with payload bytes from `entries`.
    pub fn cache_hot_upload_batch(&self, entries: &[LocalPayloadPut]) {
        if entries.is_empty() {
            return;
        }
        let mut upload_hot = self.upload_hot.lock();
        if upload_hot.budget_bytes == 0 {
            return;
        }
        for entry in entries {
            upload_hot.insert(entry.object_id, entry.data.clone());
        }
    }

    /// Persists detached staged slices to the local cache backend and upload stage store.
    pub fn persist_detached_staged_slices(
        &self,
        entries: Vec<DetachedStagedSlice>,
    ) -> Result<(), CachedStoreWriterError> {
        self.persist_writer_slices(entries, false)
    }

    // Lock in the same order as upload submission, logical pins before
    // backend mutation gates. Never reenter either from the callback.
    fn cleanup_unpinned(
        &self,
        object_ids: &[ObjectId],
        mode: PayloadCleanup,
        mut cleanup: impl FnMut(ObjectId) -> io::Result<bool>,
    ) -> Result<Vec<ObjectId>, LocalPayloadBackendError> {
        let mut removed = Vec::new();
        for chunk in object_ids.chunks(crate::PAYLOAD_REMOVAL_CHUNK_OBJECTS) {
            let mut sorted = chunk.to_vec();
            sorted.sort_unstable_by_key(|&id| (pin_stripe_index(id), id));
            sorted.dedup();
            let mut guards = Vec::new();
            let mut candidates = Vec::new();
            for group in sorted.chunk_by(|a, b| pin_stripe_index(*a) == pin_stripe_index(*b)) {
                let guard = self.pin_stripe(group[0]).lock();
                candidates.extend(group.iter().copied().filter(|&id| !guard.contains(id)));
                guards.push(guard);
            }
            removed.extend(self.local_payload_backend.cleanup_unpinned(
                &candidates,
                mode,
                &mut cleanup,
            )?);
        }
        Ok(removed)
    }

    /// Remove primary, stage and hot copies together for eligible objects.
    /// The returned IDs exclude any objects retained by other owners.
    pub fn cleanup_payloads(
        &self,
        object_ids: &[ObjectId],
        mode: PayloadCleanup,
    ) -> Result<Vec<ObjectId>, LocalPayloadBackendError> {
        self.cleanup_unpinned(object_ids, mode, |id| {
            self.upload_stage_store
                .remove(id)
                .map_err(|UploadStageStoreError::Io(error)| error)?;
            self.remove_hot_upload(id);
            Ok(true)
        })
    }

    fn rollback_staging(&self, created: &[ObjectId], links: Vec<ObjectId>) {
        let primary: HashSet<_> = created.iter().copied().collect();
        let stages: HashSet<_> = links.into_iter().collect();
        for &id in primary.union(&stages) {
            if let Err(error) = self.cleanup_unpinned(&[id], PayloadCleanup::Discard, |id| {
                if stages.contains(&id) {
                    self.upload_stage_store
                        .remove(id)
                        .map_err(|UploadStageStoreError::Io(error)| error)?;
                }
                Ok(primary.contains(&id))
            }) {
                warn!(object_id = id, ?error, "failed to roll back staged payload");
            }
        }
    }

    /// Persists writer slices using local-only storage for scratch inodes.
    pub fn persist_writer_slices(
        &self,
        entries: Vec<DetachedStagedSlice>,
        scratch: bool,
    ) -> Result<(), CachedStoreWriterError> {
        let Some(first_entry) = entries.first() else {
            return Ok(());
        };

        let started_at = Instant::now();
        let object_ids = entries
            .iter()
            .map(|entry| entry.staged.object_id)
            .collect::<Vec<_>>();
        let first_object_id = first_entry.staged.object_id;
        let puts = entries
            .iter()
            .map(|entry| LocalPayloadPut {
                object_id: entry.staged.object_id,
                data: entry.payload.clone(),
                evictable: false,
            })
            .collect::<Vec<_>>();
        let result = if scratch {
            self.local_payload_backend
                .put_scratch_batch(&puts)
                .map(|()| Vec::new())
        } else {
            self.local_payload_backend.put_writer_batch(&puts)
        };
        // Only the backend knows which writes committed. Its recovery intent
        // owns partial outputs. A retry can also include previously indexed
        // slices that have not reached upload submission yet.
        let created = result.map_err(|source| CachedStoreWriterError::LocalPayload {
            object_id: first_object_id,
            source,
        })?;
        let mut links = Vec::new();
        if !scratch
            && let Err(source) = self
                .upload_stage_store
                .link_payload_batch_tracking(&object_ids, |id| links.push(id))
        {
            self.rollback_staging(&created, links);
            return Err(CachedStoreWriterError::UploadStage {
                object_id: first_object_id,
                source,
            });
        }
        if !scratch {
            self.cache_hot_upload_batch(&puts);
        }
        let mut total_bytes = 0u64;
        for entry in &entries {
            total_bytes = total_bytes.saturating_add(saturating_u64_from_usize(entry.staged.len));
            if !scratch && entry.submit_upload {
                self.submit_staged_upload(
                    entry.staged.ino,
                    entry.staged.offset,
                    entry.staged.object_id,
                    entry.staged.content_epoch,
                    entry.staged.len,
                );
            } else {
                self.writer_counters.record_staged(entry.staged.len);
            }
        }
        self.metrics.materialize_batches.record_batch(
            saturating_u64_from_usize(entries.len()),
            total_bytes,
            started_at.elapsed(),
        );
        Ok(())
    }

    /// Removes a staged upload payload from the upload stage store.
    pub fn remove_staged_upload(&self, object_id: ObjectId) -> Result<(), UploadStageStoreError> {
        self.upload_stage_store.remove(object_id)
    }

    /// Removes a batch of staged upload payloads from the upload stage store.
    pub fn remove_staged_upload_batch(
        &self,
        object_ids: &[ObjectId],
    ) -> Result<(), UploadStageStoreError> {
        self.upload_stage_store.remove_batch(object_ids)
    }

    /// Removes an entry from the in-memory hot-upload buffer.
    pub fn remove_hot_upload(&self, object_id: ObjectId) {
        self.upload_hot.lock().remove(object_id);
    }

    /// Removes a batch of entries from the in-memory hot-upload buffer.
    pub fn remove_hot_upload_batch(&self, object_ids: &[ObjectId]) {
        let mut upload_hot = self.upload_hot.lock();
        for &object_id in object_ids {
            upload_hot.remove(object_id);
        }
    }

    /// Returns object ids that are considered dirty by the local payload backend.
    pub fn dirty_object_ids(&self) -> Vec<ObjectId> {
        self.local_payload_backend.dirty_object_ids()
    }

    /// Returns the number of objects that are considered dirty by the local payload backend.
    pub fn dirty_object_count(&self) -> usize {
        self.local_payload_backend.dirty_object_count()
    }

    /// Returns the lifecycle state for an object in the local payload backend.
    pub fn lifecycle_state(&self, object_id: ObjectId) -> LocalPayloadLifecycleState {
        self.local_payload_backend.lifecycle_state(object_id)
    }

    /// Returns whether the object is evictable (and not currently pinned).
    pub fn is_evictable(&self, object_id: ObjectId) -> bool {
        self.local_payload_backend.is_evictable(object_id) && !self.is_pinned(object_id)
    }

    /// Returns storage accounting stats for the local payload backend.
    pub fn storage_stats(&self) -> LocalPayloadStorageStats {
        self.local_payload_backend.storage_stats()
    }

    /// Returns per-object stats for the given object id.
    pub fn object_stats(&self, object_id: ObjectId) -> Option<LocalPayloadObjectStats> {
        self.local_payload_backend.object_stats(object_id)
    }

    /// Returns the set of object ids currently known to the local payload backend.
    pub fn object_ids(&self) -> Vec<ObjectId> {
        self.local_payload_backend.object_ids()
    }

    #[cfg(test)]
    fn has_no_pins(&self) -> bool {
        self.pinned
            .iter()
            .all(|stripe| stripe.lock().objects.is_empty())
    }

    fn pin_stripe(&self, object_id: ObjectId) -> &Mutex<PinnedState> {
        &self.pinned[pin_stripe_index(object_id)]
    }

    /// Pins an object so it is not evicted while in use or pending upload.
    pub fn pin(&self, object_id: ObjectId) {
        let mut pinned = self.pin_stripe(object_id).lock();
        if pinned.insert(object_id) {
            self.local_payload_backend.pin(object_id);
        }
    }

    /// Returns whether the object is currently pinned.
    pub fn is_pinned(&self, object_id: ObjectId) -> bool {
        self.pin_stripe(object_id).lock().contains(object_id)
    }

    /// Releases a pin on an object, allowing eviction once the final pin is dropped.
    pub fn unpin(&self, object_id: ObjectId) {
        let mut pinned = self.pin_stripe(object_id).lock();
        if pinned.remove(object_id) {
            self.local_payload_backend.unpin(object_id);
        }
    }

    /// Submits an upload, retaining a pin for each new accepted queue owner until terminal.
    ///
    /// Updates and ignored submissions reuse the existing owner's pin. A closed
    /// worker channel rolls back the submission and releases its provisional pin.
    pub fn submit_upload(&self, ino: u64, offset: u64, object_id: ObjectId, content_epoch: u64) {
        self.pin(object_id);
        let payload_len = self
            .local_payload_backend
            .object_stats(object_id)
            .map(|stats| stats.payload_len)
            .unwrap_or(0);
        let outcome = self.submit_pinned_upload_with_payload(
            ino,
            offset,
            (payload_len > 0).then(|| ObjectFileMapping::whole(offset, payload_len)),
            object_id,
            content_epoch,
            payload_len,
        );
        if outcome != UploadSubmitOutcome::New {
            self.unpin(object_id);
        }
    }

    /// Submits a single upload op with explicit payload geometry.
    ///
    /// Only a new accepted entry retains the provisional pin. Updates, ignored
    /// submissions and closed-channel rollback preserve the previous owner's pin.
    pub fn submit_upload_with_payload(
        &self,
        ino: u64,
        offset: u64,
        file_mapping: Option<ObjectFileMapping>,
        object_id: ObjectId,
        content_epoch: u64,
        payload_len: u64,
    ) {
        self.pin(object_id);
        let outcome = self.submit_pinned_upload_with_payload(
            ino,
            offset,
            file_mapping,
            object_id,
            content_epoch,
            payload_len,
        );
        if outcome != UploadSubmitOutcome::New {
            self.unpin(object_id);
        }
    }

    // Caller owns a provisional pin and releases it unless this creates a queue owner.
    fn submit_pinned_upload_with_payload(
        &self,
        ino: u64,
        offset: u64,
        file_mapping: Option<ObjectFileMapping>,
        object_id: ObjectId,
        content_epoch: u64,
        payload_len: u64,
    ) -> UploadSubmitOutcome {
        let (outcome, pending_count) = self.upload_queue.submit_with_payload_and_pending_count(
            ino,
            offset,
            file_mapping,
            object_id,
            content_epoch,
            payload_len,
        );
        self.metrics.upload_queue.record_submit(pending_count);
        outcome
    }

    /// Submits a batch of upload ops, retaining one pin per new queue owner.
    pub fn submit_uploads_batch(&self, ops: &[UploadOp]) {
        let mut object_ids = ops
            .iter()
            .map(|(_, _, _, object_id, _, _)| *object_id)
            .collect::<Vec<_>>();
        // Keep one logical stripe locked through its backend transition. Never
        // hold one stripe while waiting for a different backend mutation gate.
        object_ids.sort_unstable_by_key(|&id| (pin_stripe_index(id), id));
        for group in object_ids.chunk_by(|a, b| pin_stripe_index(*a) == pin_stripe_index(*b)) {
            let mut pinned = self.pin_stripe(group[0]).lock();
            let first_pins = pinned.insert_many(group.iter().copied());
            if !first_pins.is_empty() {
                self.local_payload_backend.pin_batch(&first_pins);
            }
        }
        object_ids.dedup();
        if let Err(error) = self.upload_stage_store.link_payload_batch(&object_ids) {
            warn!(
                object_count = object_ids.len(),
                error = %error,
                "failed to link upload-stage payloads before batch upload submit"
            );
        }
        for (ino, offset, file_mapping, object_id, content_epoch, payload_len) in ops {
            let outcome = self.submit_pinned_upload_with_payload(
                *ino,
                *offset,
                *file_mapping,
                *object_id,
                *content_epoch,
                *payload_len,
            );
            if outcome != UploadSubmitOutcome::New {
                self.unpin(*object_id);
            }
        }
    }

    /// Records completion for an upload op, unpinning the object if it reached terminal.
    pub fn complete_upload(&self, op: &PendingUpload) {
        let mut pending_bytes = self.pending_upload_bytes_by_object.lock();
        if self.upload_queue.complete(op) {
            self.retire_upload(op);
            #[cfg(test)]
            self.pause_upload_accounting_for_test();
            let accounted_bytes = self.record_upload_terminal(&mut pending_bytes, op.object_id);
            drop(pending_bytes);
            let bytes = match accounted_bytes {
                Some(bytes) => bytes,
                None if op.payload_len > 0 => op.payload_len,
                None => self
                    .local_payload_backend
                    .object_stats(op.object_id)
                    .map(|stats| stats.payload_len)
                    .unwrap_or(0),
            };
            self.unpin(op.object_id);
            self.metrics.upload_queue.record_complete(bytes);
        }
    }

    /// Requeues an upload op back into the upload queue.
    pub fn requeue_upload(&self, op: PendingUpload) -> bool {
        let queued = self.upload_queue.requeue(op);
        if queued {
            self.metrics.upload_queue.record_requeue();
        }
        queued
    }

    /// Requeues an upload op after rebasing it onto newer metadata.
    pub fn requeue_rebased_upload(&self, current: &PendingUpload, rebased: PendingUpload) -> bool {
        let mut pending_bytes = self.pending_upload_bytes_by_object.lock();
        let payload_len = rebased.payload_len;
        let queued = self.upload_queue.requeue_rebased(current, rebased);
        if queued {
            if let Some(bytes) = pending_bytes.get_mut(&current.object_id) {
                let previous = std::mem::replace(bytes, payload_len);
                self.writer_counters
                    .replace_pending_upload(previous, payload_len);
            }
            self.metrics.upload_queue.record_requeue();
        }
        queued
    }

    /// Cancels an upload op and unpins the object if the cancellation succeeded.
    pub fn cancel_upload(&self, op: &PendingUpload) {
        let mut pending_bytes = self.pending_upload_bytes_by_object.lock();
        if self.upload_queue.cancel(op) {
            self.retire_upload(op);
            #[cfg(test)]
            self.pause_upload_accounting_for_test();
            self.record_upload_terminal(&mut pending_bytes, op.object_id);
            drop(pending_bytes);
            self.unpin(op.object_id);
            self.metrics.upload_queue.record_cancel();
        }
    }

    fn retire_upload(&self, op: &PendingUpload) {
        let mut retired = self.retired_uploads.lock();
        retired
            .objects
            .entry(op.ino)
            .or_default()
            .insert(op.object_id);
        retired.sweep_due.insert(op.ino);
    }

    /// Local payload candidates grouped by their original inode owner.
    ///
    /// Completion or cancellation alone does not authorize deletion: callers must
    /// protect readers, pending uploads and metadata/recovery references first.
    pub fn retired_uploads(&self) -> HashMap<u64, Vec<ObjectId>> {
        self.retired_uploads
            .lock()
            .objects
            .iter()
            .map(|(&ino, objects)| (ino, objects.iter().copied().collect()))
            .collect()
    }

    /// Takes candidates of inodes with a terminal upload since their last sweep.
    ///
    /// Current objects stay candidates, so an idle mount must not rescan them.
    pub fn take_retired_upload_sweep(&self) -> HashMap<u64, Vec<ObjectId>> {
        let mut retired = self.retired_uploads.lock();
        let due = std::mem::take(&mut retired.sweep_due);
        due.into_iter()
            .filter_map(|ino| {
                let objects = retired.objects.get(&ino)?;
                Some((ino, objects.iter().copied().collect()))
            })
            .collect()
    }

    /// Marks inodes whose sweep was deferred or failed for the next pass.
    pub fn requeue_retired_upload_sweep(&self, inodes: impl IntoIterator<Item = u64>) {
        self.retired_uploads.lock().sweep_due.extend(inodes);
    }

    /// Forgets candidates only after their local payloads have been removed.
    pub fn forget_retired_uploads(&self, ino: u64, object_ids: &[ObjectId]) {
        let mut retired = self.retired_uploads.lock();
        if let Some(objects) = retired.objects.get_mut(&ino) {
            for object_id in object_ids {
                objects.remove(object_id);
            }
            if objects.is_empty() {
                retired.objects.remove(&ino);
            }
        }
    }

    /// Returns the number of currently pending uploads.
    pub fn pending_upload_count(&self) -> usize {
        self.upload_queue.pending_count()
    }

    /// Claims up to `max_items` due uploads, including delayed cancellations.
    ///
    /// Remaining dirty uploads stay queued for later calls; a partial claim
    /// does not emit another wakeup.
    pub fn claim_pending_uploads(
        &self,
        max_items: usize,
        initial_delay: Duration,
        canceled_inodes: &HashSet<u64>,
    ) -> Vec<PendingUpload> {
        self.upload_queue.claim_pending(
            max_items,
            now_unix_ms(),
            initial_delay.as_millis().min(u128::from(u64::MAX)) as u64,
            canceled_inodes,
        )
    }

    /// Earliest effective deadline of unclaimed uploads.
    pub fn next_pending_upload_deadline(&self, initial_delay: Duration) -> Option<u64> {
        self.upload_queue.next_pending_upload_deadline(
            initial_delay.as_millis().min(u128::from(u64::MAX)) as u64,
        )
    }

    /// Returns whether `op` still matches the authoritative pending upload.
    pub fn is_pending_upload_current(&self, op: &PendingUpload) -> bool {
        self.upload_queue.is_current(op)
    }

    /// Waits until the upload queue becomes idle or `timeout` elapses.
    pub async fn wait_for_uploads_idle(&self, timeout: Duration) -> bool {
        self.upload_queue.wait_for_idle(timeout).await
    }

    /// Returns a snapshot of currently pending uploads.
    pub fn snapshot_pending_uploads(&self) -> Vec<PendingUpload> {
        self.metrics.upload_queue.record_snapshot_pending();
        self.upload_queue.snapshot_pending()
    }

    /// Summarizes pending uploads without copying them.
    pub fn pending_upload_summary(&self) -> crate::upload_queue::PendingUploadSummary {
        self.upload_queue.pending_summary()
    }

    /// Returns recorded totals and the count of unknown lengths under the same lock.
    /// The summary omits object IDs to keep polling independent of queue size.
    pub fn pending_upload_totals(&self) -> (crate::upload_queue::PendingUploadSummary, usize) {
        self.upload_queue.summary(false)
    }

    /// Returns the p95 and maximum pending-upload age in milliseconds.
    pub fn pending_upload_age_stats_ms(&self) -> (u64, u64) {
        self.upload_queue.pending_age_stats_ms(now_unix_ms())
    }

    /// Returns a snapshot of pending uploads for `ino`.
    pub fn snapshot_pending_uploads_for_ino(&self, ino: u64) -> Vec<PendingUpload> {
        self.metrics.upload_queue.record_snapshot_pending();
        self.upload_queue.snapshot_pending_for_ino(ino)
    }

    /// Unique inode keys for all pending owners, including active uploads.
    pub fn pending_upload_inodes(&self) -> Vec<u64> {
        self.upload_queue.pending_inodes()
    }

    /// Snapshot descriptors starting in the inclusive file offset range.
    pub fn snapshot_pending_uploads_in_range(
        &self,
        ino: u64,
        offsets: std::ops::RangeInclusive<u64>,
    ) -> Vec<PendingUpload> {
        self.metrics.upload_queue.record_snapshot_pending();
        self.upload_queue
            .snapshot_pending_for_inodes([ino], offsets)
    }

    /// Snapshot the requested inodes together in global submission order.
    pub fn snapshot_pending_uploads_for_inodes(&self, inos: &HashSet<u64>) -> Vec<PendingUpload> {
        self.metrics.upload_queue.record_snapshot_pending();
        self.upload_queue
            .snapshot_pending_for_inodes(inos.iter().copied(), 0..=u64::MAX)
    }

    /// Returns whether the upload queue has any pending uploads for `ino`.
    pub fn has_pending_uploads_for_ino(&self, ino: u64) -> bool {
        self.upload_queue.has_pending_for_ino(ino)
    }

    /// Returns whether the upload queue has a newer pending upload for `ino`.
    pub fn has_pending_uploads_for_ino_newer_than(&self, ino: u64, content_epoch: u64) -> bool {
        self.upload_queue
            .has_pending_for_ino_newer_than(ino, content_epoch)
    }

    /// Returns the configured cache directory.
    pub fn cache_dir(&self) -> &Path {
        &self.config.cache_dir
    }

    /// Returns a snapshot of cache pipeline metrics.
    pub fn cache_pipeline_metrics(&self) -> CachePipelineMetricsSnapshot {
        let mut snapshot = self.metrics.snapshot(self.upload_queue.pending_count());
        let ingress = self.upload_queue.ingress_snapshot();
        snapshot.upload_queue.ingress_depth = ingress.depth;
        snapshot.upload_queue.ingress_capacity = ingress.capacity;
        snapshot.upload_queue.ingress_coalesced = ingress.coalesced;
        snapshot
    }

    /// Resets cache pipeline diagnostics metrics.
    pub fn reset_diagnostics_metrics(&self) {
        self.metrics.reset();
        self.upload_queue.reset_ingress_metrics();
    }

    /// Requests upload queue shutdown.
    pub async fn shutdown(&self) {
        self.upload_queue.shutdown();
    }

    fn submit_staged_upload(
        &self,
        ino: u64,
        offset: u64,
        object_id: ObjectId,
        content_epoch: u64,
        payload_len: usize,
    ) {
        self.writer_counters.record_staged(payload_len);
        let payload_len_u64 = saturating_u64_from_usize(payload_len);
        self.pin(object_id);
        // Commit accounting before a terminal operation can remove this owner.
        let mut pending_bytes = self.pending_upload_bytes_by_object.lock();
        let outcome = self.submit_pinned_upload_with_payload(
            ino,
            offset,
            (payload_len_u64 > 0).then(|| ObjectFileMapping::whole(offset, payload_len_u64)),
            object_id,
            content_epoch,
            payload_len_u64,
        );
        #[cfg(test)]
        self.pause_upload_accounting_for_test();
        if matches!(
            outcome,
            UploadSubmitOutcome::New | UploadSubmitOutcome::Updated
        ) {
            let previous = pending_bytes
                .insert(object_id, payload_len_u64)
                .unwrap_or(0);
            self.writer_counters
                .replace_pending_upload(previous, payload_len_u64);
        }
        drop(pending_bytes);
        if outcome != UploadSubmitOutcome::New {
            self.unpin(object_id);
        }
    }

    #[cfg(test)]
    fn pause_upload_accounting_for_test(&self) {
        let hook = self.upload_accounting_hook.lock().take();
        if let Some(hook) = hook {
            let _ = hook.entered.send(());
            let _ = hook.release.recv_timeout(Duration::from_secs(5));
        }
    }

    fn record_upload_terminal(
        &self,
        pending_bytes: &mut HashMap<ObjectId, u64>,
        object_id: ObjectId,
    ) -> Option<u64> {
        let bytes = pending_bytes.remove(&object_id)?;
        self.writer_counters.record_upload_terminal(bytes);
        Some(bytes)
    }
}

impl CachedStoreWriterSlice {
    /// Writes `data` at absolute `offset`, extending the dirty range as needed.
    pub fn write_at(
        &mut self,
        offset: u64,
        data: &[u8],
    ) -> Result<WriterWriteResult, CachedStoreWriterError> {
        self.write_at_inner(offset, data.len(), |writer, relative, old_len| {
            if relative == old_len {
                writer.append_to_dirty(data);
            } else {
                writer.ensure_len(relative + data.len());
                writer.copy_into_dirty(relative, data);
            }
        })
    }

    /// Writes owned `data` at absolute `offset`, retaining append pages without copying.
    pub fn write_owned_at(
        &mut self,
        offset: u64,
        data: Bytes,
    ) -> Result<WriterWriteResult, CachedStoreWriterError> {
        self.write_at_inner(offset, data.len(), |writer, relative, old_len| {
            if relative >= old_len {
                writer.ensure_len(relative);
                writer.append_owned_to_dirty(data);
            } else {
                writer.ensure_len(relative + data.len());
                writer.copy_into_dirty(relative, data.as_ref());
            }
        })
    }

    fn write_at_inner(
        &mut self,
        offset: u64,
        data_len: usize,
        write: impl FnOnce(&mut Self, usize, usize),
    ) -> Result<WriterWriteResult, CachedStoreWriterError> {
        self.validate_geometry()?;
        if offset < self.active_start {
            return Err(CachedStoreWriterError::WriteBeforeFrozen {
                offset,
                frozen_before: self.active_start,
            });
        }

        let relative = usize::try_from(offset - self.active_start)
            .map_err(|_| CachedStoreWriterError::OffsetTooLarge)?;
        let old_len = self.dirty_bytes();
        let end = relative
            .checked_add(data_len)
            .ok_or(CachedStoreWriterError::OffsetTooLarge)?;
        let absolute_end = end;
        let target_capacity = round_up_to_page(absolute_end, self.config.page_size)
            .ok_or(CachedStoreWriterError::OffsetTooLarge)?;
        self.validate_buffer_limit(target_capacity)?;
        write(self, relative, old_len);

        let dirty_delta = end.saturating_sub(old_len);
        if dirty_delta > 0 {
            self.store.writer_counters.add_dirty_bytes(dirty_delta);
        }
        let dirty_bytes = self.dirty_bytes();
        let throttled = self
            .config
            .dirty_byte_limit
            .is_some_and(|limit| dirty_bytes > limit);
        if throttled {
            self.store.writer_counters.record_throttle();
        }

        Ok(WriterWriteResult {
            accepted_bytes: data_len,
            dirty_bytes,
            throttled,
        })
    }

    /// Stages completed blocks up to `target_offset` and returns their metadata.
    ///
    /// On error, earlier successful blocks remain staged, but their metadata is not returned.
    /// The failed block and remaining bytes stay buffered for retry. Use
    /// [`Self::detach_completed_blocks`] when the caller must retain metadata across
    /// persistence failures.
    /// On link failure, the failed payload is removed on a best-effort basis. Its bytes
    /// remain in memory only after successful cleanup; dropping the writer discards them.
    /// Cleanup failures are logged and may leave a persisted dirty object until retry.
    ///
    /// # Errors
    ///
    /// Returns an error if geometry validation or block staging fails.
    pub fn flush_to(
        &mut self,
        target_offset: u64,
    ) -> Result<Vec<StagedSlice>, CachedStoreWriterError> {
        self.validate_geometry()?;
        let mut staged = Vec::new();
        while self.dirty_bytes() >= self.config.block_size
            && self
                .active_start
                .saturating_add(self.config.block_size as u64)
                <= target_offset
        {
            staged.push(self.stage_prefix(self.config.block_size)?);
        }
        Ok(staged)
    }

    /// Returns the number of whole blocks currently available to stage.
    pub fn completed_block_count(&self) -> usize {
        if self.config.block_size == 0 {
            return 0;
        }
        self.dirty_bytes() / self.config.block_size
    }

    /// Stages up to `max_blocks` completed blocks and returns their metadata.
    ///
    /// Failure, retry, and memory-only durability behavior are the same as [`Self::flush_to`].
    ///
    /// # Errors
    ///
    /// Returns an error if geometry validation or block staging fails.
    pub fn flush_completed_blocks(
        &mut self,
        max_blocks: usize,
    ) -> Result<Vec<StagedSlice>, CachedStoreWriterError> {
        self.validate_geometry()?;
        let blocks = self.completed_block_count().min(max_blocks);
        if blocks == 0 {
            return Ok(Vec::new());
        }
        let bytes = blocks.saturating_mul(self.config.block_size);
        let target_offset = self.active_start.saturating_add(bytes as u64);
        self.flush_to(target_offset)
    }

    /// Detaches up to `max_blocks` completed blocks, returning payload bytes without persisting them.
    pub fn detach_completed_blocks(
        &mut self,
        max_blocks: usize,
    ) -> Result<Vec<DetachedStagedSlice>, CachedStoreWriterError> {
        self.validate_geometry()?;
        let blocks = self.completed_block_count().min(max_blocks);
        if blocks == 0 {
            return Ok(Vec::new());
        }
        let bytes = blocks.saturating_mul(self.config.block_size);
        let target_offset = self.active_start.saturating_add(bytes as u64);
        self.detach_to(target_offset)
    }

    /// Stages all remaining dirty bytes (including a final partial block) and returns their metadata.
    ///
    /// Failure, retry, and memory-only durability behavior are the same as [`Self::flush_to`].
    /// Use [`Self::detach_finish`] to retain metadata across persistence failures.
    ///
    /// # Errors
    ///
    /// Returns an error if geometry validation or block staging fails.
    pub fn finish(&mut self) -> Result<Vec<StagedSlice>, CachedStoreWriterError> {
        self.validate_geometry()?;
        let mut staged = Vec::new();
        while self.dirty_bytes() > 0 {
            let len = self.dirty_bytes().min(self.config.block_size);
            staged.push(self.stage_prefix(len)?);
        }
        Ok(staged)
    }

    /// Detaches all remaining dirty bytes (including a final partial block) without persisting them.
    pub fn detach_finish(&mut self) -> Result<Vec<DetachedStagedSlice>, CachedStoreWriterError> {
        self.validate_geometry()?;
        let mut staged = Vec::new();
        while self.dirty_bytes() > 0 {
            let len = self.dirty_bytes().min(self.config.block_size);
            staged.push(self.detach_prefix(len)?);
        }
        Ok(staged)
    }

    /// Freezes (stages) pending dirty bytes if the writer is older than `max_age`.
    ///
    /// When staging is required, failure and retry behavior are the same as [`Self::finish`].
    ///
    /// # Errors
    ///
    /// Returns an error if staging is required and geometry validation or block staging fails.
    pub fn freeze_if_older_than(
        &mut self,
        max_age: Duration,
    ) -> Result<Vec<StagedSlice>, CachedStoreWriterError> {
        if self.dirty_bytes() == 0 || self.created_at.elapsed() < max_age {
            return Ok(Vec::new());
        }
        self.finish()
    }

    /// Reads accepted dirty bytes starting at absolute `offset` into `out`.
    pub fn read_accepted(&self, offset: u64, out: &mut [u8]) -> usize {
        if offset < self.active_start {
            return 0;
        }
        let Ok(relative) = usize::try_from(offset - self.active_start) else {
            return 0;
        };
        let dirty_bytes = self.dirty_bytes();
        if relative >= dirty_bytes {
            return 0;
        }
        let len = out.len().min(dirty_bytes - relative);
        self.copy_dirty_into(relative, &mut out[..len]);
        len
    }

    /// Returns the absolute `[start, end)` range currently retained as dirty bytes.
    pub fn accepted_range(&self) -> Option<(u64, u64)> {
        let dirty_bytes = self.dirty_bytes();
        if dirty_bytes == 0 {
            return None;
        }
        Some((
            self.active_start,
            self.active_start.saturating_add(dirty_bytes as u64),
        ))
    }

    /// Returns the current number of dirty bytes retained in memory.
    pub fn dirty_bytes(&self) -> usize {
        self.dirty_len
    }

    /// Overrides the next object id that will be assigned to a staged block.
    pub fn set_next_object_id(&mut self, next_object_id: ObjectId) {
        self.next_object_id = next_object_id;
    }

    fn stage_prefix(&mut self, len: usize) -> Result<StagedSlice, CachedStoreWriterError> {
        let started_at = Instant::now();
        let payload = self.take_prefix(len);
        let can_reuse_hot_payload = self.dirty_bytes() == 0;
        let object_id = self.next_object_id;

        let put = LocalPayloadPut {
            object_id,
            data: payload.clone(),
            evictable: false,
        };
        let created = match self.store.local_payload_backend.put_writer_batch(&[put]) {
            Ok(created) => created,
            Err(source) => {
                self.restore_staged_prefix(payload);
                return Err(CachedStoreWriterError::LocalPayload { object_id, source });
            }
        };
        if let Err(source) = self.store.upload_stage_store.link_payload(object_id) {
            self.restore_staged_prefix(payload);
            let retrying_rollback = self.pending_rollback.take() == Some(object_id);
            if (!created.is_empty() || retrying_rollback)
                && let Err(error) =
                    self.store
                        .cleanup_unpinned(&[object_id], PayloadCleanup::Discard, |_| Ok(true))
            {
                self.pending_rollback = Some(object_id);
                warn!(object_id, ?error, "failed to roll back writer payload");
            }
            return Err(CachedStoreWriterError::UploadStage { object_id, source });
        }
        self.pending_rollback = None;
        self.cache_hot_upload_if_enabled(object_id, payload, can_reuse_hot_payload);
        self.next_object_id = self.next_object_id.saturating_add(1);
        self.store.metrics.materialize_batches.record_batch(
            1,
            saturating_u64_from_usize(len),
            started_at.elapsed(),
        );
        self.store.writer_counters.subtract_dirty_bytes(len);
        if self.config.submit_upload {
            self.store.submit_staged_upload(
                self.config.ino,
                self.active_start,
                object_id,
                self.config.content_epoch,
                len,
            );
        }

        let staged = StagedSlice {
            ino: self.config.ino,
            offset: self.active_start,
            object_id,
            len,
            content_epoch: self.config.content_epoch,
        };
        self.active_start = self.active_start.saturating_add(len as u64);
        Ok(staged)
    }

    fn detach_to(
        &mut self,
        target_offset: u64,
    ) -> Result<Vec<DetachedStagedSlice>, CachedStoreWriterError> {
        self.validate_geometry()?;
        let mut staged = Vec::new();
        while self.dirty_bytes() >= self.config.block_size
            && self
                .active_start
                .saturating_add(self.config.block_size as u64)
                <= target_offset
        {
            staged.push(self.detach_prefix(self.config.block_size)?);
        }
        Ok(staged)
    }

    fn detach_prefix(&mut self, len: usize) -> Result<DetachedStagedSlice, CachedStoreWriterError> {
        self.validate_geometry()?;
        let payload = self.take_prefix(len);
        let object_id = self.next_object_id;
        let staged = StagedSlice {
            ino: self.config.ino,
            offset: self.active_start,
            object_id,
            len,
            content_epoch: self.config.content_epoch,
        };
        self.next_object_id = self.next_object_id.saturating_add(1);
        self.store.writer_counters.subtract_dirty_bytes(len);
        self.active_start = self.active_start.saturating_add(len as u64);
        Ok(DetachedStagedSlice {
            staged,
            payload,
            submit_upload: self.config.submit_upload,
        })
    }

    fn restore_staged_prefix(&mut self, payload: Bytes) {
        if payload.is_empty() {
            return;
        }
        let mut restored = VecDeque::new();
        let mut copied = 0usize;
        while copied < payload.len() {
            let take = (payload.len() - copied).min(self.config.page_size);
            restored.push_back(WriterPage::Owned(payload.slice(copied..copied + take)));
            copied += take;
        }
        restored.append(&mut self.pages);
        self.pages = restored;
        self.dirty_len = self.dirty_len.saturating_add(payload.len());
    }

    fn cache_hot_upload_if_enabled(
        &self,
        object_id: ObjectId,
        payload: Bytes,
        can_reuse_payload: bool,
    ) {
        let mut upload_hot = self.store.upload_hot.lock();
        if upload_hot.budget_bytes > 0 {
            let payload = if can_reuse_payload {
                payload
            } else {
                Bytes::copy_from_slice(payload.as_ref())
            };
            upload_hot.insert(object_id, payload);
        }
    }

    fn ensure_len(&mut self, target_len: usize) {
        while self.dirty_len < target_len {
            if self
                .pages
                .back()
                .is_none_or(|page| page.len() >= self.config.page_size)
            {
                let remaining = target_len - self.dirty_len;
                self.pages
                    .push_back(WriterPage::Mutable(BytesMut::with_capacity(
                        remaining.min(self.config.page_size),
                    )));
            }
            // INVARIANT: the branch above creates a page whenever the deque is
            // empty or the previous tail cannot accept more bytes.
            #[expect(
                clippy::expect_used,
                reason = "page deque is populated by the preceding branch"
            )]
            let page = self
                .pages
                .back_mut()
                .expect("page exists after push")
                .make_mut(self.config.page_size);
            let remaining = target_len - self.dirty_len;
            let append = remaining.min(self.config.page_size - page.len());
            page.resize(page.len() + append, 0);
            self.dirty_len += append;
        }
    }

    fn append_to_dirty(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            if self
                .pages
                .back()
                .is_none_or(|page| page.len() >= self.config.page_size)
            {
                let capacity = self
                    .config
                    .page_size
                    .min(data.len().max(MIN_WRITER_PAGE_ALLOCATION));
                self.pages
                    .push_back(WriterPage::Mutable(BytesMut::with_capacity(capacity)));
            }
            #[expect(
                clippy::expect_used,
                reason = "page deque is populated by the preceding branch"
            )]
            let page = self
                .pages
                .back_mut()
                .expect("page exists after push")
                .make_mut(self.config.page_size);
            let take = data.len().min(self.config.page_size - page.len());
            page.extend_from_slice(&data[..take]);
            self.dirty_len += take;
            data = &data[take..];
        }
    }

    fn append_owned_to_dirty(&mut self, mut data: Bytes) {
        while !data.is_empty() {
            match self.pages.back_mut() {
                Some(page) if page.len() < self.config.page_size => {
                    let page = page.make_mut(self.config.page_size);
                    let take = data.len().min(self.config.page_size - page.len());
                    let prefix = data.split_to(take);
                    page.extend_from_slice(prefix.as_ref());
                    self.dirty_len += take;
                    continue;
                }
                _ => {}
            }
            if data.len() <= self.config.page_size {
                self.dirty_len += data.len();
                self.pages.push_back(WriterPage::Owned(data));
                break;
            }
            // Keep page boundaries stable while Bytes::split_to shares the
            // original allocation instead of copying the payload.
            let take = data.len().min(self.config.page_size);
            let page = data.split_to(take);
            self.dirty_len += page.len();
            self.pages.push_back(WriterPage::Owned(page));
        }
    }

    fn copy_into_dirty(&mut self, relative: usize, data: &[u8]) {
        let mut write_pos = relative;
        let mut copied = 0usize;
        let mut page_base = 0usize;
        for page in &mut self.pages {
            let page_end = page_base + page.len();
            if write_pos >= page_end {
                page_base = page_end;
                continue;
            }
            let start = write_pos.saturating_sub(page_base);
            let page = page.make_mut(self.config.page_size);
            let take = (page.len() - start).min(data.len() - copied);
            page[start..start + take].copy_from_slice(&data[copied..copied + take]);
            copied += take;
            write_pos += take;
            if copied == data.len() {
                return;
            }
            page_base = page_end;
        }
        debug_assert_eq!(copied, data.len());
    }

    fn copy_dirty_into(&self, relative: usize, out: &mut [u8]) {
        let mut read_pos = relative;
        let mut copied = 0usize;
        let mut page_base = 0usize;
        for page in &self.pages {
            let page_end = page_base + page.len();
            if read_pos >= page_end {
                page_base = page_end;
                continue;
            }
            let start = read_pos.saturating_sub(page_base);
            let take = (page.len() - start).min(out.len() - copied);
            out[copied..copied + take].copy_from_slice(&page.as_slice()[start..start + take]);
            copied += take;
            read_pos += take;
            if copied == out.len() {
                return;
            }
            page_base = page_end;
        }
        debug_assert_eq!(copied, out.len());
    }

    fn copy_prefix_to_bytes(&self, len: usize) -> Bytes {
        let mut payload = BytesMut::with_capacity(len);
        let mut remaining = len;
        for page in &self.pages {
            let take = remaining.min(page.len());
            payload.extend_from_slice(&page.as_slice()[..take]);
            remaining -= take;
            if remaining == 0 {
                break;
            }
        }
        debug_assert_eq!(remaining, 0);
        payload.freeze()
    }

    fn drop_prefix(&mut self, mut len: usize) {
        while len > 0 {
            let Some(front) = self.pages.front_mut() else {
                break;
            };
            let front_len = front.len();
            if len < front_len {
                let _ = front.split_to_bytes(len);
                break;
            }
            self.pages.pop_front();
            len -= front_len;
        }
        while self.pages.front().is_some_and(WriterPage::is_empty) {
            self.pages.pop_front();
        }
    }

    fn take_prefix(&mut self, len: usize) -> Bytes {
        debug_assert!(len <= self.dirty_len);
        if len == 0 {
            return Bytes::new();
        }
        let payload = match self.pages.front().map(WriterPage::len) {
            Some(front_len) if len == front_len => {
                // INVARIANT: front_len came from the current front page.
                #[expect(
                    clippy::expect_used,
                    reason = "front length was read from the current front page"
                )]
                self.pages
                    .pop_front()
                    .expect("front page exists")
                    .into_bytes()
            }
            Some(front_len) if len < front_len => {
                // INVARIANT: front_len came from the current front page.
                #[expect(
                    clippy::expect_used,
                    reason = "front length was read from the current front page"
                )]
                self.pages
                    .front_mut()
                    .expect("front page exists")
                    .split_to_bytes(len)
            }
            _ => {
                let payload = self.copy_prefix_to_bytes(len);
                self.drop_prefix(len);
                payload
            }
        };
        while self.pages.front().is_some_and(WriterPage::is_empty) {
            self.pages.pop_front();
        }
        self.dirty_len = self.dirty_len.saturating_sub(len);
        payload
    }

    fn validate_buffer_limit(&self, requested: usize) -> Result<(), CachedStoreWriterError> {
        let limit = self
            .config
            .max_buffer_bytes
            .unwrap_or(DEFAULT_WRITER_MAX_BUFFER_BYTES);
        if requested > limit {
            return Err(CachedStoreWriterError::BufferLimitExceeded { requested, limit });
        }
        Ok(())
    }

    fn validate_geometry(&self) -> Result<(), CachedStoreWriterError> {
        if self.config.block_size == 0 || self.config.page_size == 0 {
            Err(CachedStoreWriterError::InvalidPageGeometry)
        } else {
            Ok(())
        }
    }
}

impl Drop for CachedStoreWriterSlice {
    fn drop(&mut self) {
        let remaining_dirty = self.dirty_bytes();
        if remaining_dirty > 0 {
            self.store
                .writer_counters
                .subtract_dirty_bytes(remaining_dirty);
        }
    }
}

fn round_up_to_page(len: usize, page_size: usize) -> Option<usize> {
    len.div_ceil(page_size).checked_mul(page_size)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::open_local_payload_backend;
    use crate::runtime::{
        LocalPayloadBackendConfig, LocalPayloadBackendRuntime, LocalPayloadLayout,
    };

    fn temp_cached_store(dir: &tempfile::TempDir) -> (Arc<CachedStore>, mpsc::Receiver<()>) {
        let backend =
            open_local_payload_backend(dir.path(), "00000000-0000-0000-0000-000000000001")
                .expect("open backend")
                .backend;
        CachedStore::open(CachedStoreConfig::new(dir.path()), backend).expect("open cached store")
    }

    fn temp_cached_store_with_budget(
        dir: &tempfile::TempDir,
        budget_bytes: u64,
    ) -> (
        Arc<CachedStore>,
        mpsc::Receiver<()>,
        Arc<LocalPayloadBackendRuntime>,
    ) {
        LocalPayloadLayout::from_cache_root(dir.path())
            .provision()
            .expect("provision local payload layout");
        let backend = Arc::new(
            LocalPayloadBackendRuntime::open_with_budget(
                LocalPayloadBackendConfig {
                    cache_root: dir.path().to_path_buf(),
                    volume_uuid: [1; 16],
                },
                Some(budget_bytes),
            )
            .expect("open budgeted backend"),
        );
        let (store, rx) = CachedStore::open(CachedStoreConfig::new(dir.path()), backend.clone())
            .expect("open cached store");
        (store, rx, backend)
    }

    async fn recv_one(store: &CachedStore, rx: &mut mpsc::Receiver<()>) -> PendingUpload {
        rx.recv().await.expect("upload wakeup");
        store
            .claim_pending_uploads(1, Duration::ZERO, &HashSet::new())
            .into_iter()
            .next()
            .expect("claimed upload")
    }

    fn try_recv_one(store: &CachedStore, rx: &mut mpsc::Receiver<()>) -> PendingUpload {
        rx.try_recv().expect("upload wakeup");
        store
            .claim_pending_uploads(1, Duration::ZERO, &HashSet::new())
            .into_iter()
            .next()
            .expect("claimed upload")
    }

    fn writer_config() -> CachedStoreWriterConfig {
        CachedStoreWriterConfig {
            ino: 7,
            base_offset: 0,
            first_object_id: 10_000,
            content_epoch: 3,
            block_size: 8,
            page_size: 4,
            dirty_byte_limit: None,
            max_buffer_bytes: None,
            submit_upload: true,
        }
    }

    #[derive(Clone)]
    struct RecordedPayloadPut {
        object_id: ObjectId,
        data: Bytes,
        used_owned_entry_point: bool,
    }

    #[derive(Clone)]
    struct RecordingOwnedPayloadBackend {
        inner: Arc<dyn LocalPayloadBackend>,
        puts: Arc<Mutex<Vec<RecordedPayloadPut>>>,
        fail_next_owned_put: Arc<std::sync::atomic::AtomicBool>,
        fail_next_remove: Arc<std::sync::atomic::AtomicBool>,
        evict_on_unpinned_stats: Arc<std::sync::atomic::AtomicBool>,
        object_stats_calls: Arc<AtomicU64>,
        pin_transition_hook: Arc<Mutex<Option<PinTransitionHook>>>,
    }

    struct PinTransitionHook {
        unpin_only: bool,
        entered: std::sync::mpsc::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    }

    impl RecordingOwnedPayloadBackend {
        fn new(inner: Arc<dyn LocalPayloadBackend>) -> Self {
            Self {
                inner,
                puts: Arc::new(Mutex::new(Vec::new())),
                fail_next_owned_put: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                fail_next_remove: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                evict_on_unpinned_stats: Arc::default(),
                object_stats_calls: Arc::default(),
                pin_transition_hook: Arc::default(),
            }
        }

        fn failing_next_owned_put(inner: Arc<dyn LocalPayloadBackend>) -> Self {
            Self {
                inner,
                puts: Arc::new(Mutex::new(Vec::new())),
                fail_next_owned_put: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                fail_next_remove: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                evict_on_unpinned_stats: Arc::default(),
                object_stats_calls: Arc::default(),
                pin_transition_hook: Arc::default(),
            }
        }

        fn take_owned_puts(&self) -> Vec<RecordedPayloadPut> {
            std::mem::take(&mut *self.puts.lock())
        }

        fn pause_pin_transition(&self, unpin: bool) {
            let mut hook = self.pin_transition_hook.lock();
            if hook.as_ref().is_some_and(|hook| hook.unpin_only && !unpin) {
                return;
            }
            let next_hook = hook.take();
            drop(hook);
            if let Some(hook) = next_hook {
                hook.entered.send(()).unwrap();
                hook.release.recv_timeout(Duration::from_secs(5)).unwrap();
            }
        }
    }

    impl LocalPayloadBackend for RecordingOwnedPayloadBackend {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        fn get(&self, object_id: u64) -> Option<Bytes> {
            self.inner.get(object_id)
        }

        fn read_into(&self, object_id: u64, data_offset: usize, out: &mut [u8]) -> Option<usize> {
            self.inner.read_into(object_id, data_offset, out)
        }

        fn get_for_upload(&self, object_id: u64) -> Option<Bytes> {
            self.inner.get_for_upload(object_id)
        }

        fn contains(&self, object_id: u64) -> bool {
            self.inner.contains(object_id)
        }

        fn advise_will_need(&self, object_id: u64) {
            self.inner.advise_will_need(object_id);
        }

        fn put(
            &self,
            object_id: u64,
            data: &[u8],
            evictable: bool,
        ) -> Result<(), crate::local::LocalPayloadBackendError> {
            let owned = Bytes::copy_from_slice(data);
            self.puts.lock().push(RecordedPayloadPut {
                object_id,
                data: owned,
                used_owned_entry_point: false,
            });
            self.inner.put(object_id, data, evictable)
        }

        fn put_writer_batch(
            &self,
            entries: &[LocalPayloadPut],
        ) -> Result<Vec<u64>, crate::local::LocalPayloadBackendError> {
            if self
                .fail_next_owned_put
                .swap(false, std::sync::atomic::Ordering::AcqRel)
            {
                return Err(crate::local::LocalPayloadBackendError::Other(Box::new(
                    std::io::Error::other("injected owned put failure"),
                )));
            }
            self.puts
                .lock()
                .extend(entries.iter().map(|put| RecordedPayloadPut {
                    object_id: put.object_id,
                    data: put.data.clone(),
                    used_owned_entry_point: true,
                }));
            self.inner.put_writer_batch(entries)
        }

        fn sync_data(&self) -> Result<(), crate::local::LocalPayloadBackendError> {
            self.inner.sync_data()
        }

        fn run_pressure_maintenance(&self) -> Result<(), crate::local::LocalPayloadBackendError> {
            self.inner.run_pressure_maintenance()
        }

        fn mark_uploading(
            &self,
            object_id: u64,
        ) -> Result<(), crate::local::LocalPayloadBackendError> {
            self.inner.mark_uploading(object_id)
        }

        fn mark_upload_failed(
            &self,
            object_id: u64,
        ) -> Result<(), crate::local::LocalPayloadBackendError> {
            self.inner.mark_upload_failed(object_id)
        }

        fn mark_uploaded(
            &self,
            object_id: u64,
        ) -> Result<(), crate::local::LocalPayloadBackendError> {
            self.inner.mark_uploaded(object_id)
        }

        fn pin(&self, object_id: u64) {
            self.pause_pin_transition(false);
            self.inner.pin(object_id);
        }

        fn unpin(&self, object_id: u64) {
            self.pause_pin_transition(true);
            self.inner.unpin(object_id);
        }

        fn pin_batch(&self, object_ids: &[u64]) {
            self.pause_pin_transition(false);
            self.inner.pin_batch(object_ids);
        }

        fn remove(&self, object_id: u64) -> Result<(), crate::local::LocalPayloadBackendError> {
            self.inner.remove(object_id)
        }

        fn cleanup_unpinned(
            &self,
            ids: &[u64],
            mode: crate::local::PayloadCleanup,
            cleanup: &mut dyn FnMut(u64) -> std::io::Result<bool>,
        ) -> Result<Vec<u64>, crate::local::LocalPayloadBackendError> {
            if self.fail_next_remove.swap(false, Ordering::SeqCst) {
                return Err(std::io::Error::other("injected remove failure").into());
            }
            self.inner.cleanup_unpinned(ids, mode, cleanup)
        }

        fn remove_batch(
            &self,
            object_ids: &[u64],
        ) -> Result<(), crate::local::LocalPayloadBackendError> {
            self.inner.remove_batch(object_ids)
        }

        fn dirty_object_ids(&self) -> Vec<u64> {
            self.inner.dirty_object_ids()
        }

        fn lifecycle_state(&self, object_id: u64) -> LocalPayloadLifecycleState {
            self.inner.lifecycle_state(object_id)
        }

        fn is_evictable(&self, object_id: u64) -> bool {
            self.inner.is_evictable(object_id)
        }

        fn try_storage_stats(&self) -> Option<LocalPayloadStorageStats> {
            self.inner.try_storage_stats()
        }

        fn object_stats(&self, object_id: u64) -> Option<LocalPayloadObjectStats> {
            self.object_stats_calls.fetch_add(1, Ordering::Relaxed);
            let stats = self.inner.object_stats(object_id);
            if self.evict_on_unpinned_stats.load(Ordering::SeqCst)
                && self.inner.is_evictable(object_id)
            {
                self.inner.remove(object_id).unwrap();
            }
            stats
        }

        fn object_ids(&self) -> Vec<u64> {
            self.inner.object_ids()
        }
    }

    #[test]
    fn writer_slice_accepts_in_order_writes_into_pages() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);
        let mut writer = cached_store.open_writer_slice(writer_config());

        writer.write_at(0, b"abcd").expect("write first page");
        writer.write_at(4, b"ef").expect("write tail");

        let mut out = [0; 6];
        assert_eq!(writer.read_accepted(0, &mut out), 6);
        assert_eq!(&out, b"abcdef");
        assert_eq!(writer.dirty_bytes(), 6);
        assert!(cached_store.snapshot_writer_counters().dirty_bytes >= 6);
    }

    #[test]
    fn writer_slice_owned_append_detaches_without_copying_single_page() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);
        let mut writer = cached_store.open_writer_slice(writer_config());
        let payload = Bytes::from(Vec::from(&b"page"[..]));
        let payload_ptr = payload.as_ptr();

        writer
            .write_owned_at(0, payload)
            .expect("write owned payload");
        let detached = writer.detach_finish().expect("detach payload");

        assert_eq!(detached[0].payload.as_ptr(), payload_ptr);
    }

    #[test]
    fn writer_slice_consecutive_owned_appends_merge_tail_page() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);
        let mut writer = cached_store.open_writer_slice(writer_config());

        writer
            .write_owned_at(0, Bytes::from(Vec::from(&b"ab"[..])))
            .expect("first owned append");
        writer
            .write_owned_at(2, Bytes::from(Vec::from(&b"cd"[..])))
            .expect("second owned append");

        assert_eq!(writer.pages.len(), 1);
        assert!(matches!(writer.pages.front(), Some(WriterPage::Mutable(_))));
        let mut out = [0; 4];
        assert_eq!(writer.read_accepted(0, &mut out), 4);
        assert_eq!(&out, b"abcd");
    }

    #[test]
    fn writer_slice_zero_fills_sparse_gap_before_offset() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);
        let mut writer = cached_store.open_writer_slice(writer_config());

        writer.write_at(4, b"tail").expect("sparse write");

        let mut out = [0xff; 8];
        assert_eq!(writer.read_accepted(0, &mut out), 8);
        assert_eq!(&out[..4], &[0, 0, 0, 0]);
        assert_eq!(&out[4..], b"tail");
    }

    #[test]
    fn writer_slice_owned_sparse_append_keeps_payload_page() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);
        let mut writer = cached_store.open_writer_slice(writer_config());
        let payload = Bytes::from(Vec::from(&b"tail"[..]));
        let payload_ptr = payload.as_ptr();

        writer
            .write_owned_at(8, payload)
            .expect("owned sparse write");

        let mut out = [0xff; 12];
        assert_eq!(writer.read_accepted(0, &mut out), 12);
        assert_eq!(&out[..8], &[0; 8]);
        assert_eq!(&out[8..], b"tail");
        let Some(WriterPage::Owned(page)) = writer.pages.back() else {
            panic!("sparse owned append should keep an owned tail page");
        };
        assert_eq!(page.as_ptr(), payload_ptr);
    }

    #[tokio::test]
    async fn writer_slice_full_block_flush_stages_and_registers_upload() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, mut rx) = temp_cached_store(&dir);
        let mut writer = cached_store.open_writer_slice(writer_config());

        writer.write_at(0, b"abcdefgh").expect("write full block");
        let staged = writer.flush_to(8).expect("flush full block");

        assert_eq!(staged.len(), 1);
        assert_eq!(staged[0].offset, 0);
        assert_eq!(staged[0].len, 8);
        assert_eq!(staged[0].object_id, 10_000);
        assert_eq!(
            cached_store
                .get_staged_for_upload(staged[0].object_id)
                .expect("staged payload")
                .as_ref(),
            b"abcdefgh"
        );
        let op = recv_one(&cached_store, &mut rx).await;
        assert_eq!(op.object_id, staged[0].object_id);
        assert_eq!(op.ino, 7);
        assert_eq!(op.offset, 0);
    }

    #[test]
    fn cleanup_unpinned_preserves_hot_and_staged_copies_until_last_pin() {
        let dir = studiofs_test_support::workspace_target_tempdir("cleanup-hot-");
        let backend =
            open_local_payload_backend(dir.path(), "00000000-0000-0000-0000-000000000001")
                .unwrap()
                .backend;
        let (store, _rx) = CachedStore::open(
            CachedStoreConfig::new(dir.path()).with_upload_hot_bytes(64),
            backend.clone(),
        )
        .unwrap();
        let mut writer = store.open_writer_slice(writer_config());
        writer.write_at(0, b"abcdefgh").unwrap();
        let id = writer.flush_to(8).unwrap()[0].object_id;
        let op = store.snapshot_pending_uploads_for_ino(7).pop().unwrap();
        backend.pin(id);
        let cleanup = || {
            store
                .cleanup_payloads(&[id], PayloadCleanup::Discard)
                .unwrap()
        };
        assert!(cleanup().is_empty());
        store.cancel_upload(&op);
        assert!(!store.is_pinned(id));
        assert!(cleanup().is_empty());
        assert!(store.contains(id));
        assert!(store.has_staged_upload(id));
        assert!(store.get_hot_upload(id).is_some());
        backend.unpin(id);
        assert_eq!(cleanup(), [id]);
        assert!(!store.contains(id));
        assert!(!store.has_staged_upload(id));
        assert!(store.get_hot_upload(id).is_none());
    }

    #[test]
    fn staging_link_failure_preserves_unsubmitted_batch_and_rolls_back_new_outputs() {
        let dir = studiofs_test_support::workspace_target_tempdir("stage-retry-");
        let (store, _rx) = temp_cached_store(&dir);
        let mut config = writer_config();
        config.submit_upload = false;
        let mut writer = store.open_writer_slice(config);
        writer
            .write_at(0, b"abcdefghabcdefghabcdefghabcdefghabcdefgh")
            .unwrap();
        let entries = writer.detach_completed_blocks(5).unwrap();
        assert_eq!(entries.len(), 5);
        store
            .persist_detached_staged_slices(entries[..1].to_vec())
            .unwrap();
        store.put(10_001, b"abcdefgh", false).unwrap();
        // A prior primary eviction may have left only the upload stage.
        store.put(10_002, b"abcdefgh", false).unwrap();
        store.link_upload_stage_batch(&[10_002]).unwrap();
        store.remove(10_002).unwrap();
        let layout = LocalPayloadLayout::from_cache_root(dir.path());
        let path = layout.upload_stage_object_path(10_004);
        let parent = path.parent().unwrap();
        std::fs::create_dir_all(parent.parent().unwrap()).unwrap();
        std::fs::File::create(parent).unwrap();
        assert!(matches!(
            store.persist_detached_staged_slices(entries),
            Err(CachedStoreWriterError::UploadStage { .. })
        ));
        assert_eq!(store.pending_upload_count(), 0);
        for id in [10_000, 10_001] {
            assert_eq!(
                store.local_payload_backend.get(id).as_deref(),
                Some(b"abcdefgh".as_slice())
            );
        }
        assert!(store.has_staged_upload(10_000));
        assert!(!store.has_staged_upload(10_001));
        assert_eq!(
            store.get_staged_for_upload(10_002).as_deref(),
            Some(b"abcdefgh".as_slice())
        );
        assert!(!store.has_staged_upload(10_003));
        for id in [10_002, 10_003, 10_004] {
            assert!(!store.contains(id));
        }
    }

    #[test]
    fn staging_link_failure_preserves_unsubmitted_single_payload() {
        let dir = studiofs_test_support::workspace_target_tempdir("stage-retry-");
        let (store, _rx) = temp_cached_store(&dir);
        store.put(10_000, b"abcdefgh", false).unwrap();
        let layout = LocalPayloadLayout::from_cache_root(dir.path());
        let path = layout.upload_stage_object_path(10_000);
        let parent = path.parent().unwrap();
        std::fs::create_dir_all(parent.parent().unwrap()).unwrap();
        std::fs::File::create(parent).unwrap();
        let mut writer = store.open_writer_slice(writer_config());
        writer.write_at(0, b"abcdefgh").unwrap();
        assert!(matches!(
            writer.flush_to(8),
            Err(CachedStoreWriterError::UploadStage { .. })
        ));
        assert_eq!(
            store.local_payload_backend.get(10_000).as_deref(),
            Some(b"abcdefgh".as_slice())
        );
        assert_eq!(writer.dirty_bytes(), 8);
    }

    #[test]
    fn detached_persist_retry_keeps_existing_payload_after_batch_error() {
        for submit_upload in [true, false] {
            assert_retry_keeps_existing_payload(submit_upload);
        }
    }

    fn assert_retry_keeps_existing_payload(submit_upload: bool) {
        let dir = studiofs_test_support::workspace_target_tempdir("pending-retry-");
        let inner = open_local_payload_backend(dir.path(), "00000000-0000-0000-0000-000000000001")
            .unwrap()
            .backend;
        let backend = Arc::new(RecordingOwnedPayloadBackend::new(inner));
        let (store, _rx) =
            CachedStore::open(CachedStoreConfig::new(dir.path()), backend.clone()).unwrap();
        let mut config = writer_config();
        config.submit_upload = submit_upload;
        let mut writer = store.open_writer_slice(config);
        writer.write_at(0, b"abcdefgh").unwrap();
        let detached = writer.detach_completed_blocks(1).unwrap();
        store
            .persist_detached_staged_slices(detached.clone())
            .unwrap();
        let object = detached[0].staged.object_id;
        // Force a put for a new neighbor alongside the already persisted slice.
        writer.write_at(8, b"ijklmnop").unwrap();
        let mut retry = detached;
        retry.extend(writer.detach_completed_blocks(1).unwrap());
        backend.fail_next_owned_put.store(true, Ordering::SeqCst);
        assert!(matches!(
            store.persist_detached_staged_slices(retry),
            Err(CachedStoreWriterError::LocalPayload { .. })
        ));
        assert_eq!(
            store.get_for_upload(object).as_deref(),
            Some(b"abcdefgh".as_slice())
        );
        assert_eq!(store.is_pinned(object), submit_upload);
        assert!(store.has_staged_upload(object));
        assert_eq!(store.pending_upload_count(), usize::from(submit_upload));
    }

    #[test]
    fn detached_persist_without_upload_does_not_report_pending_upload_bytes() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, mut rx) = temp_cached_store(&dir);
        let mut config = writer_config();
        config.submit_upload = false;
        let mut writer = cached_store.open_writer_slice(config);

        writer.write_at(0, b"abcdefgh").expect("write full block");
        let detached = writer
            .detach_completed_blocks(1)
            .expect("detach completed block");
        cached_store
            .persist_detached_staged_slices(detached)
            .expect("persist detached block");

        let counters = cached_store.snapshot_writer_counters();
        assert_eq!(counters.staged_bytes, 8);
        assert_eq!(counters.staged_slices, 1);
        assert_eq!(counters.pending_upload_bytes, 0);
        assert_eq!(cached_store.pending_upload_count(), 0);
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn detached_persist_with_upload_counts_pending_bytes_once() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, mut rx) = temp_cached_store(&dir);
        let mut writer = cached_store.open_writer_slice(writer_config());

        writer.write_at(0, b"abcdefgh").expect("write full block");
        let detached = writer
            .detach_completed_blocks(1)
            .expect("detach completed block");
        cached_store
            .persist_detached_staged_slices(detached)
            .expect("persist detached block");

        let counters = cached_store.snapshot_writer_counters();
        assert_eq!(counters.staged_bytes, 8);
        assert_eq!(counters.staged_slices, 1);
        assert_eq!(counters.pending_upload_bytes, 8);
        let op = try_recv_one(&cached_store, &mut rx);
        assert_eq!(op.object_id, 10_000);
    }

    #[test]
    fn detached_persist_reuses_payload_for_hot_upload_cache() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let inner_backend =
            open_local_payload_backend(dir.path(), "00000000-0000-0000-0000-000000000001")
                .expect("open backend")
                .backend;
        let backend = Arc::new(RecordingOwnedPayloadBackend::new(inner_backend));
        let backend_for_store: Arc<dyn LocalPayloadBackend> = backend.clone();
        let (cached_store, _rx) = CachedStore::open(
            CachedStoreConfig::new(dir.path()).with_upload_hot_bytes(64),
            backend_for_store,
        )
        .expect("open cached store");
        let mut writer = cached_store.open_writer_slice(writer_config());

        writer.write_at(0, b"abcdefgh").expect("write full block");
        let detached = writer
            .detach_completed_blocks(1)
            .expect("detach completed block");
        cached_store
            .persist_detached_staged_slices(detached)
            .expect("persist detached block");

        let recorded = backend.take_owned_puts();
        assert_eq!(recorded.len(), 1);
        let hot = cached_store
            .get_hot_upload(recorded[0].object_id)
            .expect("hot upload payload");
        assert_eq!(recorded[0].data.as_ptr(), hot.as_ptr());
    }

    #[test]
    fn writer_slice_full_block_flush_uses_compact_hot_upload_payload() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let inner_backend =
            open_local_payload_backend(dir.path(), "00000000-0000-0000-0000-000000000001")
                .expect("open backend")
                .backend;
        let backend = Arc::new(RecordingOwnedPayloadBackend::new(inner_backend));
        let backend_for_store = Arc::clone(&backend);
        let (cached_store, _rx) = CachedStore::open(
            CachedStoreConfig::new(dir.path()).with_upload_hot_bytes(64),
            backend_for_store,
        )
        .expect("open cached store");
        let mut writer = cached_store.open_writer_slice(writer_config());

        writer.write_at(0, b"abcdefgh").expect("write full block");
        let staged = writer.flush_to(8).expect("flush full block");

        assert_eq!(staged.len(), 1);
        let recorded = backend.take_owned_puts();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].object_id, staged[0].object_id);
        assert_eq!(recorded[0].data.as_ref(), b"abcdefgh");
        assert!(
            recorded[0].used_owned_entry_point,
            "writer staging should hand frozen payload ownership to the backend"
        );

        let hot = cached_store
            .get_hot_upload(staged[0].object_id)
            .expect("hot upload payload");
        assert_eq!(hot.as_ref(), b"abcdefgh");
        assert_eq!(
            recorded[0].data.as_ptr(),
            hot.as_ptr(),
            "hot upload cache should reuse an already detached staged slice"
        );
    }

    #[test]
    fn writer_slice_hot_upload_copies_payload_when_dirty_tail_remains() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let inner_backend =
            open_local_payload_backend(dir.path(), "00000000-0000-0000-0000-000000000001")
                .expect("open backend")
                .backend;
        let backend = Arc::new(RecordingOwnedPayloadBackend::new(inner_backend));
        let backend_for_store = Arc::clone(&backend);
        let (cached_store, _rx) = CachedStore::open(
            CachedStoreConfig::new(dir.path()).with_upload_hot_bytes(64),
            backend_for_store,
        )
        .expect("open cached store");
        let mut writer = cached_store.open_writer_slice(writer_config());

        writer
            .write_at(0, b"abcdefghijkl")
            .expect("write block and tail");
        let staged = writer.flush_to(8).expect("flush full block");

        assert_eq!(staged.len(), 1);
        assert_eq!(writer.dirty_bytes(), 4);
        let recorded = backend.take_owned_puts();
        assert_eq!(recorded.len(), 1);
        let hot = cached_store
            .get_hot_upload(staged[0].object_id)
            .expect("hot upload payload");

        assert_eq!(recorded[0].data.as_ref(), b"abcdefgh");
        assert_eq!(hot.as_ref(), b"abcdefgh");
        assert_ne!(
            recorded[0].data.as_ptr(),
            hot.as_ptr(),
            "hot cache should not retain the writer allocation when dirty tail remains"
        );
    }

    #[test]
    fn writer_slice_keeps_dirty_prefix_retryable_after_owned_put_failure() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let inner_backend =
            open_local_payload_backend(dir.path(), "00000000-0000-0000-0000-000000000001")
                .expect("open backend")
                .backend;
        let backend = Arc::new(RecordingOwnedPayloadBackend::failing_next_owned_put(
            inner_backend,
        ));
        let (cached_store, _rx) =
            CachedStore::open(CachedStoreConfig::new(dir.path()), backend).expect("open store");
        let mut writer = cached_store.open_writer_slice(writer_config());

        writer.write_at(0, b"abcdefgh").expect("write full block");
        let err = writer.flush_to(8).expect_err("injected put failure");

        assert!(matches!(err, CachedStoreWriterError::LocalPayload { .. }));
        assert_eq!(writer.dirty_bytes(), 8);
        assert_eq!(cached_store.snapshot_writer_counters().dirty_bytes, 8);

        let mut accepted = [0_u8; 8];
        assert_eq!(writer.read_accepted(0, &mut accepted), 8);
        assert_eq!(&accepted, b"abcdefgh");

        let staged = writer.flush_to(8).expect("retry flush");
        assert_eq!(staged.len(), 1);
        assert_eq!(
            cached_store
                .get_staged_for_upload(staged[0].object_id)
                .expect("retry staged payload")
                .as_ref(),
            b"abcdefgh"
        );
        assert_eq!(writer.dirty_bytes(), 0);
    }

    #[test]
    fn writer_slice_keeps_dirty_prefix_retryable_after_upload_stage_failure() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);
        let mut other_config = writer_config();
        other_config.first_object_id = 20_000;
        let mut other_writer = cached_store.open_writer_slice(other_config);
        other_writer.write_at(0, b"retained").expect("other write");
        other_writer.flush_to(8).expect("other accepted upload");
        let mut writer = cached_store.open_writer_slice(writer_config());
        let layout = LocalPayloadLayout::from_cache_root(dir.path());
        let stage_path = layout.upload_stage_object_path(10_000);
        let stage_parent = stage_path.parent().expect("stage parent");
        std::fs::create_dir_all(stage_parent.parent().expect("stage grandparent"))
            .expect("stage grandparent dir");
        std::fs::File::create(stage_parent).expect("stage parent obstruction");

        writer.write_at(0, b"abcdefgh").expect("write full block");
        let err = writer.flush_to(8).expect_err("injected stage failure");

        assert!(matches!(
            err,
            CachedStoreWriterError::UploadStage {
                object_id: 10_000,
                ..
            }
        ));
        assert_eq!(writer.dirty_bytes(), 8);
        assert_eq!(cached_store.snapshot_writer_counters().dirty_bytes, 8);

        let mut accepted = [0; 8];
        assert_eq!(writer.read_accepted(0, &mut accepted), 8);
        assert_eq!(&accepted, b"abcdefgh");
        assert!(!layout.payload_object_path(10_000).exists());
        assert!(
            cached_store
                .local_payload_backend
                .object_stats(10_000)
                .is_none()
        );
        assert!(
            !cached_store
                .local_payload_backend
                .dirty_object_ids()
                .contains(&10_000)
        );
        assert_eq!(cached_store.pending_upload_count(), 1);
        assert_eq!(
            cached_store
                .get_staged_for_upload(20_000)
                .expect("accepted upload retained")
                .as_ref(),
            b"retained"
        );
        assert!(layout.payload_object_path(20_000).exists());

        std::fs::remove_file(stage_parent).expect("remove stage obstruction");
        let staged = writer.flush_to(8).expect("retry flush");

        assert_eq!(staged.len(), 1);
        assert_eq!(staged[0].object_id, 10_000);
        assert_eq!(
            cached_store
                .get_staged_for_upload(staged[0].object_id)
                .expect("retry staged payload")
                .as_ref(),
            b"abcdefgh"
        );
        assert_eq!(writer.dirty_bytes(), 0);
    }

    #[test]
    fn writer_slice_retry_cleans_payload_after_link_and_remove_failure() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let inner = open_local_payload_backend(dir.path(), "00000000-0000-0000-0000-000000000001")
            .expect("open backend")
            .backend;
        let backend = Arc::new(RecordingOwnedPayloadBackend::new(inner));
        backend.fail_next_remove.store(true, Ordering::SeqCst);
        let (store, _rx) =
            CachedStore::open(CachedStoreConfig::new(dir.path()), backend).expect("open store");
        let mut writer = store.open_writer_slice(writer_config());
        let layout = LocalPayloadLayout::from_cache_root(dir.path());
        let stage_path = layout.upload_stage_object_path(10_000);
        let parent = stage_path.parent().expect("stage parent");
        std::fs::create_dir_all(parent.parent().expect("grandparent")).expect("create grandparent");
        std::fs::File::create(parent).expect("obstruct stage");
        writer.write_at(0, b"abcdefgh").expect("write");

        assert!(matches!(
            writer.flush_to(8),
            Err(CachedStoreWriterError::UploadStage {
                object_id: 10_000,
                ..
            })
        ));
        let mut bytes = [0; 8];
        assert_eq!(writer.read_accepted(0, &mut bytes), 8);
        assert_eq!(&bytes, b"abcdefgh");
        assert_eq!(writer.dirty_bytes(), 8);
        assert_eq!(store.snapshot_writer_counters().dirty_bytes, 8);
        assert_eq!(store.pending_upload_count(), 0);
        assert_eq!(store.local_payload_backend.dirty_object_ids(), vec![10_000]);
        assert!(layout.payload_object_path(10_000).exists());

        // Retry with the link still obstructed; the one-shot removal failure is gone.
        assert!(writer.flush_to(8).is_err());
        assert!(store.local_payload_backend.dirty_object_ids().is_empty());
        assert!(store.local_payload_backend.object_stats(10_000).is_none());
        assert!(!layout.payload_object_path(10_000).exists());
        assert_eq!(writer.read_accepted(0, &mut bytes), 8);
        assert_eq!(&bytes, b"abcdefgh");
        assert_eq!(store.pending_upload_count(), 0);

        std::fs::remove_file(parent).expect("clear obstruction");
        let staged = writer.flush_to(8).expect("successful retry");
        assert_eq!(staged[0].object_id, 10_000);
        assert_eq!(store.pending_upload_count(), 1);
        assert_eq!(
            store
                .get_staged_for_upload(10_000)
                .expect("staged bytes")
                .as_ref(),
            b"abcdefgh"
        );
        assert_eq!(writer.dirty_bytes(), 0);
    }

    #[test]
    fn writer_slice_multi_block_flush_failure_keeps_successful_prefix_staged() {
        assert_multi_block_failure_keeps_successful_prefix_staged(false);
    }

    #[test]
    fn writer_slice_multi_block_finish_failure_keeps_successful_prefix_staged() {
        assert_multi_block_failure_keeps_successful_prefix_staged(true);
    }

    fn assert_multi_block_failure_keeps_successful_prefix_staged(finish: bool) {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);
        let mut writer = cached_store.open_writer_slice(writer_config());
        let layout = LocalPayloadLayout::from_cache_root(dir.path());
        let stage_path = layout.upload_stage_object_path(10_001);
        let stage_parent = stage_path.parent().expect("stage parent");
        std::fs::create_dir_all(stage_parent.parent().expect("stage grandparent"))
            .expect("stage grandparent dir");
        std::fs::File::create(stage_parent).expect("second block obstruction");
        writer.write_at(0, b"abcdefghijklmnop").expect("two blocks");

        let err = if finish {
            writer.finish()
        } else {
            writer.flush_to(16)
        }
        .expect_err("second block link failure");
        assert!(matches!(
            err,
            CachedStoreWriterError::UploadStage {
                object_id: 10_001,
                ..
            }
        ));
        assert_eq!(
            cached_store
                .get_staged_for_upload(10_000)
                .expect("first block retained")
                .as_ref(),
            b"abcdefgh"
        );
        assert!(layout.payload_object_path(10_000).exists());
        assert!(!layout.payload_object_path(10_001).exists());
        assert_eq!(cached_store.pending_upload_count(), 1);
        let mut tail = [0; 8];
        assert_eq!(writer.read_accepted(8, &mut tail), 8);
        assert_eq!(&tail, b"ijklmnop");
        assert_eq!(writer.dirty_bytes(), 8);

        std::fs::remove_file(stage_parent).expect("remove second block obstruction");
        let staged = if finish {
            writer.finish()
        } else {
            writer.flush_to(16)
        }
        .expect("retry second block");
        // Characterize direct staging: retry does not recover the first block's metadata.
        // MountedWriterStack retains detached metadata instead of using this path.
        assert_eq!(staged.len(), 1);
        assert_eq!(staged[0].object_id, 10_001);
        assert_eq!(staged[0].offset, 8);
        assert_eq!(cached_store.pending_upload_count(), 2);
        assert_eq!(writer.dirty_bytes(), 0);
    }

    #[test]
    fn writer_slice_flush_completed_blocks_leaves_partial_tail_buffered() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);
        let mut writer = cached_store.open_writer_slice(writer_config());

        writer
            .write_at(0, b"abcdefghijkl")
            .expect("write one full block and one partial tail");
        let staged = writer
            .flush_completed_blocks(usize::MAX)
            .expect("flush completed blocks");

        assert_eq!(staged.len(), 1);
        assert_eq!(staged[0].offset, 0);
        assert_eq!(staged[0].len, 8);
        assert_eq!(writer.dirty_bytes(), 4);
        let mut tail = [0_u8; 4];
        assert_eq!(writer.read_accepted(8, &mut tail), 4);
        assert_eq!(&tail, b"ijkl");
    }

    #[test]
    fn writer_slice_sequential_append_preserves_overwrite_path() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);
        let mut writer = cached_store.open_writer_slice(writer_config());

        writer.write_at(0, b"abcd").expect("append first page");
        writer.write_at(4, b"efgh").expect("append second page");
        writer.write_at(8, b"ijkl").expect("append third page");
        writer
            .write_at(4, b"EF")
            .expect("overwrite inside dirty pages");

        let mut out = [0_u8; 12];
        assert_eq!(writer.read_accepted(0, &mut out), out.len());
        assert_eq!(&out, b"abcdEFghijkl");
        assert_eq!(cached_store.writer_dirty_growth_bytes(), 12);
        writer.finish().unwrap();
        assert_eq!(cached_store.snapshot_writer_counters().dirty_bytes, 0);
        assert_eq!(cached_store.writer_dirty_growth_bytes(), 12);
    }

    #[test]
    fn writer_slice_small_append_preallocates_minimum_page_capacity() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);
        let mut config = writer_config();
        config.block_size = 1024 * 1024;
        config.page_size = 1024 * 1024;
        let mut writer = cached_store.open_writer_slice(config);

        writer.write_at(0, b"x").expect("small append");

        assert!(writer.pages[0].capacity() >= MIN_WRITER_PAGE_ALLOCATION);
    }

    #[test]
    fn writer_slice_finish_stages_partial_tail() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);
        let mut writer = cached_store.open_writer_slice(writer_config());

        writer.write_at(0, b"abc").expect("write partial tail");
        let staged = writer.finish().expect("finish partial");

        assert_eq!(staged.len(), 1);
        assert_eq!(staged[0].len, 3);
        assert_eq!(
            cached_store
                .get_staged_for_upload(staged[0].object_id)
                .expect("staged tail")
                .as_ref(),
            b"abc"
        );
        assert_eq!(writer.dirty_bytes(), 0);
    }

    #[test]
    fn writer_slice_age_threshold_freezes_dirty_tail() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);
        let mut writer = cached_store.open_writer_slice(writer_config());

        writer.write_at(0, b"aged").expect("write dirty tail");
        let staged = writer
            .freeze_if_older_than(Duration::ZERO)
            .expect("age threshold freeze");

        assert_eq!(staged.len(), 1);
        assert_eq!(
            cached_store
                .get_staged_for_upload(staged[0].object_id)
                .expect("staged aged tail")
                .as_ref(),
            b"aged"
        );
    }

    #[test]
    fn writer_slice_staged_payload_survives_reopen_under_same_cache_root() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let object_id = {
            let (cached_store, _rx) = temp_cached_store(&dir);
            let mut writer = cached_store.open_writer_slice(writer_config());
            writer.write_at(0, b"recover").expect("write payload");
            writer.finish().expect("finish payload")[0].object_id
        };

        let (reopened, _rx) = temp_cached_store(&dir);

        assert_eq!(
            reopened
                .get_staged_for_upload(object_id)
                .expect("recovered staged payload")
                .as_ref(),
            b"recover"
        );
    }

    #[test]
    fn writer_slice_pressure_accounting_reports_throttle_events() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);
        let mut config = writer_config();
        config.dirty_byte_limit = Some(4);
        let mut writer = cached_store.open_writer_slice(config);

        let result = writer.write_at(0, b"abcde").expect("write over limit");

        assert!(result.throttled);
        let counters = cached_store.snapshot_writer_counters();
        assert_eq!(counters.throttle_events, 1);
        assert!(counters.dirty_bytes >= 5);
    }

    #[test]
    fn writer_slice_rejects_sparse_write_before_allocating_past_buffer_limit() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);
        let mut config = writer_config();
        config.max_buffer_bytes = Some(8);
        let mut writer = cached_store.open_writer_slice(config);

        let err = writer.write_at(1024, b"x").expect_err("buffer limit");

        assert!(matches!(
            err,
            CachedStoreWriterError::BufferLimitExceeded {
                requested: 1028,
                limit: 8
            }
        ));
        assert_eq!(writer.dirty_bytes(), 0);
        assert_eq!(cached_store.snapshot_writer_counters().dirty_bytes, 0);
    }

    #[test]
    fn writer_slice_default_buffer_limit_rejects_unbounded_sparse_gap() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);
        let mut writer = cached_store.open_writer_slice(writer_config());

        let offset = u64::try_from(DEFAULT_WRITER_MAX_BUFFER_BYTES).unwrap() + 1;
        let err = writer
            .write_at(offset, b"x")
            .expect_err("default buffer limit");

        assert!(matches!(
            err,
            CachedStoreWriterError::BufferLimitExceeded { limit, .. }
                if limit == DEFAULT_WRITER_MAX_BUFFER_BYTES
        ));
        assert_eq!(writer.dirty_bytes(), 0);
        assert_eq!(cached_store.snapshot_writer_counters().dirty_bytes, 0);
    }

    #[test]
    fn writer_slice_rejects_write_when_rounded_capacity_exceeds_buffer_limit() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);
        let mut config = writer_config();
        config.page_size = 16;
        config.max_buffer_bytes = Some(8);
        let mut writer = cached_store.open_writer_slice(config);

        let err = writer
            .write_at(0, b"abcdefgh")
            .expect_err("rounded capacity exceeds limit");

        assert!(matches!(
            err,
            CachedStoreWriterError::BufferLimitExceeded {
                requested: 16,
                limit: 8
            }
        ));
        assert_eq!(writer.dirty_bytes(), 0);
        assert_eq!(cached_store.snapshot_writer_counters().dirty_bytes, 0);
    }

    #[test]
    fn writer_slice_drop_releases_unstaged_dirty_byte_accounting() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);

        {
            let mut writer = cached_store.open_writer_slice(writer_config());
            writer.write_at(0, b"dirty").expect("write dirty tail");
            assert_eq!(cached_store.snapshot_writer_counters().dirty_bytes, 5);
        }

        assert_eq!(cached_store.snapshot_writer_counters().dirty_bytes, 0);
    }

    #[test]
    fn writer_slice_flushes_multiple_blocks_and_keeps_tail_readable() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);
        let mut writer = cached_store.open_writer_slice(writer_config());

        writer
            .write_at(0, b"abcdefghijklmnopqr")
            .expect("write two blocks and tail");
        let staged = writer.flush_to(16).expect("flush full blocks");

        assert_eq!(staged.len(), 2);
        assert_eq!(staged[0].offset, 0);
        assert_eq!(staged[1].offset, 8);
        let mut tail = [0; 2];
        assert_eq!(writer.read_accepted(16, &mut tail), 2);
        assert_eq!(&tail, b"qr");
        assert_eq!(writer.dirty_bytes(), 2);
    }

    #[test]
    fn upload_transition_batch_submission_overlaps_terminal_cleanup_without_leaks() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let inner = temp_cached_store(&dir).0.local_payload_backend.clone();
        let backend = Arc::new(RecordingOwnedPayloadBackend::new(inner));
        let (store, _rx) =
            CachedStore::open(CachedStoreConfig::new(dir.path()), backend.clone()).unwrap();
        store.put(101, b"payload", false).unwrap();
        store.put(102, b"other", false).unwrap();
        store.submit_staged_upload(1, 0, 101, 3, 7);
        let previous = store.snapshot_pending_uploads().pop().unwrap();
        let (pin_entered_tx, pin_entered_rx) = std::sync::mpsc::channel();
        let (pin_release_tx, pin_release_rx) = std::sync::mpsc::channel();
        *backend.pin_transition_hook.lock() = Some(PinTransitionHook {
            unpin_only: false,
            entered: pin_entered_tx,
            release: pin_release_rx,
        });
        let (terminal_entered_tx, terminal_entered_rx) = std::sync::mpsc::channel();
        let (terminal_release_tx, terminal_release_rx) = std::sync::mpsc::channel();
        *store.upload_accounting_hook.lock() = Some(UploadAccountingHook {
            entered: terminal_entered_tx,
            release: terminal_release_rx,
        });
        let batch_store = Arc::clone(&store);
        let batch = std::thread::spawn(move || {
            batch_store.submit_uploads_batch(&[
                (1, 0, Some(ObjectFileMapping::whole(0, 7)), 101, 3, 7),
                (1, 8, Some(ObjectFileMapping::whole(8, 5)), 102, 3, 5),
                (1, 8, Some(ObjectFileMapping::whole(8, 5)), 102, 3, 5),
            ])
        });
        pin_entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let terminal_store = Arc::clone(&store);
        let terminal = std::thread::spawn(move || terminal_store.complete_upload(&previous));
        terminal_entered_rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        assert_eq!(store.pending_upload_count(), 0);
        terminal_release_tx.send(()).unwrap();
        pin_release_tx.send(()).unwrap();
        batch.join().unwrap();
        terminal.join().unwrap();
        assert_eq!(store.snapshot_writer_counters().pending_upload_bytes, 0);
        assert!(store.pending_upload_bytes_by_object.lock().is_empty());
        assert_eq!(store.pin_stripe(101).lock().objects.get(&101), Some(&1));
        assert_eq!(store.pin_stripe(102).lock().objects.get(&102), Some(&1));
        let metrics = store.cache_pipeline_metrics().upload_queue;
        assert_eq!(metrics.submitted, 4);
        assert_eq!(metrics.pending_depth_peak, 2);
        for op in store.snapshot_pending_uploads() {
            store.mark_uploaded(op.object_id).unwrap();
            store.complete_upload(&op);
            assert!(store.local_payload_backend.is_evictable(op.object_id));
        }
        assert_eq!(store.pending_upload_count(), 0);
        assert!(store.has_no_pins());
    }

    #[test]
    fn upload_transition_submit_pins_before_reading_payload_stats() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let inner = temp_cached_store(&dir).0.local_payload_backend.clone();
        let backend = Arc::new(RecordingOwnedPayloadBackend::new(inner));
        let (store, _rx) =
            CachedStore::open(CachedStoreConfig::new(dir.path()), backend.clone()).unwrap();
        store.put(101, b"payload", false).unwrap();
        store.mark_uploaded(101).unwrap();
        backend
            .evict_on_unpinned_stats
            .store(true, Ordering::SeqCst);
        assert!(store.local_payload_backend.is_evictable(101));
        store.submit_upload(1, 0, 101, 3);
        assert_eq!(store.get_for_upload(101).as_deref(), Some(&b"payload"[..]));
        let op = store.snapshot_pending_uploads().pop().unwrap();
        assert_eq!(op.payload_len, 7);
        store.complete_upload(&op);
        assert!(store.has_no_pins());
    }

    #[test]
    fn upload_transition_zero_byte_staging_does_not_read_completion_stats() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let inner = temp_cached_store(&dir).0.local_payload_backend.clone();
        let backend = Arc::new(RecordingOwnedPayloadBackend::new(inner));
        let (store, _rx) =
            CachedStore::open(CachedStoreConfig::new(dir.path()), backend.clone()).unwrap();
        store.submit_staged_upload(1, 0, 101, 3, 0);
        assert_eq!(
            store.pending_upload_bytes_by_object.lock().get(&101),
            Some(&0)
        );
        let op = store.snapshot_pending_uploads().pop().unwrap();
        store.complete_upload(&op);
        assert_eq!(backend.object_stats_calls.load(Ordering::Relaxed), 0);
        assert_eq!(
            store.cache_pipeline_metrics().upload_queue.completed_bytes,
            0
        );
        assert_eq!(store.snapshot_writer_counters().pending_upload_bytes, 0);
        assert!(store.pending_upload_bytes_by_object.lock().is_empty());
        assert!(store.has_no_pins());
    }

    #[test]
    fn upload_transition_completion_uses_known_payload_length_or_legacy_stats() {
        for payload_len in [7, 0] {
            let dir = studiofs_test_support::workspace_target_tempdir("test-");
            let inner = temp_cached_store(&dir).0.local_payload_backend.clone();
            let backend = Arc::new(RecordingOwnedPayloadBackend::new(inner));
            let (store, _rx) =
                CachedStore::open(CachedStoreConfig::new(dir.path()), backend.clone()).unwrap();
            store.put(101, b"payload", false).unwrap();
            store.submit_upload_with_payload(
                1,
                0,
                (payload_len > 0).then(|| ObjectFileMapping::whole(0, payload_len)),
                101,
                3,
                payload_len,
            );
            let op = store.snapshot_pending_uploads().pop().unwrap();
            store.complete_upload(&op);
            assert_eq!(
                store.cache_pipeline_metrics().upload_queue.completed_bytes,
                7
            );
            assert_eq!(
                backend.object_stats_calls.load(Ordering::Relaxed),
                u64::from(payload_len == 0)
            );
        }
    }

    #[test]
    fn upload_transition_staged_backend_transitions_do_not_hold_accounting_lock() {
        for unpin_only in [false, true] {
            let dir = studiofs_test_support::workspace_target_tempdir("test-");
            let inner = temp_cached_store(&dir).0.local_payload_backend.clone();
            let backend = Arc::new(RecordingOwnedPayloadBackend::new(inner));
            let (store, rx) =
                CachedStore::open(CachedStoreConfig::new(dir.path()), backend.clone()).unwrap();
            let _rx = if unpin_only {
                drop(rx);
                None
            } else {
                Some(rx)
            };
            store.put(101, b"payload", false).unwrap();
            let (entered_tx, entered_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            *backend.pin_transition_hook.lock() = Some(PinTransitionHook {
                unpin_only,
                entered: entered_tx,
                release: release_rx,
            });
            let background = Arc::clone(&store);
            let thread =
                std::thread::spawn(move || background.submit_staged_upload(1, 0, 101, 3, 7));
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let accounting_was_free = store.pending_upload_bytes_by_object.try_lock().is_some();
            release_tx.send(()).unwrap();
            thread.join().unwrap();
            assert!(
                accounting_was_free,
                "backend pin/unpin waits must be outside accounting lock"
            );
            if let Some(op) = store.snapshot_pending_uploads().pop() {
                store.complete_upload(&op);
            }
            assert_eq!(store.snapshot_writer_counters().pending_upload_bytes, 0);
            assert!(store.has_no_pins());
        }
    }

    #[test]
    fn upload_transition_staged_and_terminal_transitions_lock_pending_byte_accounting() {
        for transition in 0..3 {
            let dir = studiofs_test_support::workspace_target_tempdir("test-");
            let (store, _rx) = temp_cached_store(&dir);
            store.put(101, b"payload", false).unwrap();
            let previous = if transition == 0 {
                None
            } else {
                store.submit_staged_upload(1, 0, 101, 3, 7);
                store.snapshot_pending_uploads().pop()
            };
            let (entered_tx, entered_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            *store.upload_accounting_hook.lock() = Some(UploadAccountingHook {
                entered: entered_tx,
                release: release_rx,
            });
            let background = Arc::clone(&store);
            let thread = std::thread::spawn(move || match transition {
                0 => background.submit_staged_upload(1, 0, 101, 3, 7),
                1 => background.complete_upload(&previous.unwrap()),
                _ => background.cancel_upload(&previous.unwrap()),
            });
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let accounting_was_locked = store.pending_upload_bytes_by_object.try_lock().is_none();
            let current = store.snapshot_pending_uploads().pop();
            let competing_store = Arc::clone(&store);
            let competing = std::thread::spawn(move || {
                if transition == 0 {
                    competing_store.complete_upload(&current.unwrap());
                } else {
                    competing_store.submit_staged_upload(1, 0, 101, 4, 7);
                }
            });
            release_tx.send(()).unwrap();
            thread.join().unwrap();
            competing.join().unwrap();
            assert!(
                accounting_was_locked,
                "accounting transition {transition} must be serialized with queue ownership"
            );
            if let Some(current) = store.snapshot_pending_uploads().pop() {
                store.complete_upload(&current);
            }
            assert_eq!(store.snapshot_writer_counters().pending_upload_bytes, 0);
            assert!(store.pending_upload_bytes_by_object.lock().is_empty());
            assert!(store.has_no_pins());
        }
    }

    #[test]
    fn upload_transition_rebased_staged_bytes_follow_accepted_geometry() {
        for payload_len in [3, 0, 9] {
            let dir = studiofs_test_support::workspace_target_tempdir("test-");
            let (store, rx) = temp_cached_store(&dir);
            store.submit_staged_upload(1, 0, 101, 3, 7);
            let old = store.snapshot_pending_uploads().pop().unwrap();
            let rebased = PendingUpload {
                offset: 8,
                file_mapping: Some(ObjectFileMapping::whole(2, 9)),
                content_epoch: 4,
                payload_len,
                ..old.clone()
            };
            assert!(store.requeue_rebased_upload(&old, rebased.clone()));
            assert_eq!(
                store.snapshot_writer_counters().pending_upload_bytes,
                payload_len
            );
            assert_eq!(
                store.pending_upload_bytes_by_object.lock().get(&101),
                Some(&payload_len)
            );
            // Neither a stale candidate nor closed dispatch may reattribute bytes.
            assert!(!store.requeue_rebased_upload(&old, old.clone()));
            drop(rx);
            let rejected = PendingUpload {
                payload_len: 99,
                ..rebased.clone()
            };
            assert!(!store.requeue_rebased_upload(&rebased, rejected));
            assert_eq!(store.snapshot_pending_uploads(), vec![rebased.clone()]);
            assert_eq!(
                store.snapshot_writer_counters().pending_upload_bytes,
                payload_len
            );
            store.complete_upload(&old);
            assert_eq!(
                store.snapshot_writer_counters().pending_upload_bytes,
                payload_len
            );
            store.complete_upload(&rebased);
            assert_eq!(
                store.cache_pipeline_metrics().upload_queue.completed_bytes,
                payload_len
            );
            assert_eq!(store.snapshot_writer_counters().pending_upload_bytes, 0);
            assert!(store.pending_upload_bytes_by_object.lock().is_empty());
            assert!(store.has_no_pins());
        }
    }

    #[test]
    fn upload_transition_staged_pending_bytes_follow_accepted_updates() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (store, _rx) = temp_cached_store(&dir);
        store.put(101, b"payload", false).unwrap();
        store.submit_staged_upload(1, 0, 101, 3, 7);
        store.submit_staged_upload(1, 8, 102, 3, 5);
        let other = store
            .snapshot_pending_uploads()
            .into_iter()
            .find(|op| op.object_id == 102)
            .unwrap();
        let previous = store
            .snapshot_pending_uploads()
            .into_iter()
            .find(|op| op.object_id == 101)
            .unwrap();
        for (ino, offset, epoch) in [(1, 0, 3), (1, 0, 2), (2, 0, 4), (1, 8, 3)] {
            store.submit_staged_upload(ino, offset, 101, epoch, 99);
            assert_eq!(store.snapshot_writer_counters().pending_upload_bytes, 12);
            assert_eq!(
                store.pending_upload_bytes_by_object.lock().get(&101),
                Some(&7)
            );
        }
        store.submit_staged_upload(1, 8, 101, 4, 99);
        assert_eq!(store.snapshot_writer_counters().pending_upload_bytes, 104);
        let moved = store
            .snapshot_pending_uploads()
            .into_iter()
            .find(|op| op.object_id == 101)
            .unwrap();
        assert_eq!(moved.offset, 8);
        store.complete_upload(&previous);
        assert_eq!(store.snapshot_writer_counters().pending_upload_bytes, 104);
        store.submit_staged_upload(1, 0, 101, 5, 9);
        assert_eq!(store.snapshot_writer_counters().pending_upload_bytes, 14);
        store.complete_upload(&moved);
        assert_eq!(store.snapshot_writer_counters().pending_upload_bytes, 14);
        let current = store
            .snapshot_pending_uploads()
            .into_iter()
            .find(|op| op.object_id == 101)
            .unwrap();
        store.cancel_upload(&current);
        assert_eq!(store.snapshot_writer_counters().pending_upload_bytes, 5);
        store.cancel_upload(&other);
        assert_eq!(store.snapshot_writer_counters().pending_upload_bytes, 0);
        assert!(store.pending_upload_bytes_by_object.lock().is_empty());
    }

    #[test]
    fn upload_transition_closed_staging_does_not_count_pending_bytes() {
        for detached in [false, true] {
            let dir = studiofs_test_support::workspace_target_tempdir("test-");
            let (store, rx) = temp_cached_store(&dir);
            drop(rx);
            let mut writer = store.open_writer_slice(writer_config());
            writer.write_at(0, b"abcdefgh").unwrap();
            if detached {
                let entries = writer.detach_completed_blocks(1).unwrap();
                store.persist_detached_staged_slices(entries).unwrap();
            } else {
                writer.flush_to(8).unwrap();
            }
            let counters = store.snapshot_writer_counters();
            assert_eq!(counters.staged_bytes, 8);
            assert_eq!(counters.pending_upload_bytes, 0);
            assert!(store.pending_upload_bytes_by_object.lock().is_empty());
            assert_eq!(store.pending_upload_count(), 0);
            assert!(store.has_no_pins());
            assert_eq!(
                store.get_for_upload(10_000).as_deref(),
                Some(&b"abcdefgh"[..])
            );
            assert!(!store.local_payload_backend.is_evictable(10_000));
        }
    }

    #[test]
    fn upload_transition_closed_staged_update_preserves_pending_bytes() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (store, rx) = temp_cached_store(&dir);
        store.put(101, b"payload", false).unwrap();
        store.submit_staged_upload(1, 0, 101, 3, 7);
        let previous = store.snapshot_pending_uploads().pop().unwrap();
        drop(rx);
        store.submit_staged_upload(1, 0, 101, 4, 99);
        assert_eq!(store.snapshot_pending_uploads(), vec![previous.clone()]);
        assert_eq!(store.snapshot_writer_counters().pending_upload_bytes, 7);
        assert_eq!(
            store.pending_upload_bytes_by_object.lock().get(&101),
            Some(&7)
        );
        store.complete_upload(&previous);
        assert_eq!(store.snapshot_writer_counters().pending_upload_bytes, 0);
        assert!(store.pending_upload_bytes_by_object.lock().is_empty());
    }

    #[test]
    fn unrelated_pin_completes_during_backend_transition() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let inner = temp_cached_store(&dir).0.local_payload_backend.clone();
        let backend = Arc::new(RecordingOwnedPayloadBackend::new(inner));
        let (store, _rx) =
            CachedStore::open(CachedStoreConfig::new(dir.path()), backend.clone()).unwrap();
        let (entered, ready) = std::sync::mpsc::channel();
        let (release, wait) = std::sync::mpsc::channel();
        *backend.pin_transition_hook.lock() = Some(PinTransitionHook {
            unpin_only: false,
            entered,
            release: wait,
        });
        let first = Arc::clone(&store);
        let blocked = std::thread::spawn(move || first.pin(101));
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        let second = Arc::clone(&store);
        let (done, result) = std::sync::mpsc::channel();
        let independent = std::thread::spawn(move || {
            second.pin(102);
            second.unpin(102);
            done.send(()).unwrap();
        });
        let progress = result.recv_timeout(Duration::from_secs(2));
        release.send(()).unwrap();
        blocked.join().unwrap();
        independent.join().unwrap();
        progress.unwrap();
        assert!(store.is_pinned(101));
        assert!(!store.is_pinned(102));
    }

    #[test]
    fn upload_transition_backend_pin_transitions_hold_the_logical_pin_lock() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let inner = temp_cached_store(&dir).0.local_payload_backend.clone();
        let backend = Arc::new(RecordingOwnedPayloadBackend::new(inner));
        let (store, _rx) =
            CachedStore::open(CachedStoreConfig::new(dir.path()), backend.clone()).unwrap();
        store.put(101, b"payload", false).unwrap();
        store.put(102, b"payload", false).unwrap();
        // Pause exactly before the backend transition; logical state must stay
        // locked until it finishes so another owner cannot overtake it.
        for transition in 0..3 {
            let (entered_tx, entered_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            *backend.pin_transition_hook.lock() = Some(PinTransitionHook {
                unpin_only: false,
                entered: entered_tx,
                release: release_rx,
            });
            let background = Arc::clone(&store);
            let thread = std::thread::spawn(move || match transition {
                0 => background.pin(101),
                1 => background.unpin(101),
                _ => background.submit_uploads_batch(&[
                    (1, 0, Some(ObjectFileMapping::whole(0, 7)), 101, 3, 7),
                    (1, 7, Some(ObjectFileMapping::whole(7, 7)), 102, 3, 7),
                ]),
            });
            entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            let was_locked = store.pin_stripe(101).try_lock().is_none();
            let other_available = store.pin_stripe(102).try_lock().is_some();
            release_tx.send(()).unwrap();
            thread.join().unwrap();
            assert!(
                other_available,
                "transition {transition} locked another stripe"
            );
            assert!(
                was_locked,
                "backend transition {transition} must not be overtaken"
            );
        }
    }

    #[test]
    fn upload_transition_ignored_submissions_retain_only_the_active_upload_pin() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (store, _rx) = temp_cached_store(&dir);
        store.put(101, b"payload", false).unwrap();
        store.submit_upload(1, 0, 101, 3);
        for (ino, offset, epoch) in [(1, 0, 3), (1, 0, 2), (2, 0, 4), (1, 8, 4)] {
            store.submit_upload(ino, offset, 101, epoch);
        }
        assert_eq!(store.pin_stripe(101).lock().objects.get(&101), Some(&1));
        let op = store.snapshot_pending_uploads().pop().unwrap();
        store.mark_uploaded(101).unwrap();
        assert!(!store.local_payload_backend.is_evictable(101));
        store.complete_upload(&op);
        store.complete_upload(&op);
        assert_eq!(store.pin_stripe(101).lock().objects.get(&101), None);
        assert!(store.local_payload_backend.is_evictable(101));
    }

    #[test]
    fn upload_transition_duplicate_batches_keep_one_pin_per_object() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (store, _rx) = temp_cached_store(&dir);
        store.put(101, b"payload", false).unwrap();
        store.put(102, b"other", false).unwrap();
        let ops = [
            (1, 0, Some(ObjectFileMapping::whole(0, 7)), 101, 3, 7),
            (1, 0, Some(ObjectFileMapping::whole(0, 7)), 101, 2, 7),
            (1, 0, Some(ObjectFileMapping::whole(0, 7)), 101, 4, 7),
            (1, 8, Some(ObjectFileMapping::whole(8, 5)), 102, 3, 5),
        ];
        store.submit_uploads_batch(&ops);
        store.submit_uploads_batch(&ops);
        assert_eq!(store.pin_stripe(101).lock().objects.get(&101), Some(&1));
        assert_eq!(store.pin_stripe(102).lock().objects.get(&102), Some(&1));
        for op in store.snapshot_pending_uploads() {
            store.mark_uploaded(op.object_id).unwrap();
            store.complete_upload(&op);
            assert!(store.local_payload_backend.is_evictable(op.object_id));
        }
        assert!(store.has_no_pins());
        assert_eq!(store.pending_upload_count(), 0);
    }

    #[test]
    fn upload_transition_epoch_update_and_rebase_reuse_the_upload_pin() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (store, _rx) = temp_cached_store(&dir);
        store.put(101, b"payload", false).unwrap();
        store.pin(101); // Independent reader owns another reference.
        store.submit_upload(1, 0, 101, 2);
        let old = store.snapshot_pending_uploads().pop().unwrap();
        store.submit_upload(1, 0, 101, 3);
        store.complete_upload(&old);
        let current = store.snapshot_pending_uploads().pop().unwrap();
        let rebased = PendingUpload {
            offset: 8,
            content_epoch: 4,
            ..current.clone()
        };
        assert!(store.requeue_rebased_upload(&current, rebased.clone()));
        assert_eq!(store.pin_stripe(101).lock().objects.get(&101), Some(&2));
        store.mark_uploaded(101).unwrap();
        store.complete_upload(&current);
        assert!(!store.local_payload_backend.is_evictable(101));
        store.complete_upload(&rebased);
        assert_eq!(store.pin_stripe(101).lock().objects.get(&101), Some(&1));
        store.unpin(101);
        assert!(store.local_payload_backend.is_evictable(101));
    }

    #[test]
    fn upload_transition_closed_submission_releases_only_provisional_pins() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (store, rx) = temp_cached_store(&dir);
        store.put(101, b"payload", false).unwrap();
        store.put(102, b"other", false).unwrap();
        drop(rx);
        store.submit_upload(1, 0, 101, 3);
        store.submit_uploads_batch(&[
            (1, 0, Some(ObjectFileMapping::whole(0, 7)), 101, 3, 7),
            (1, 8, Some(ObjectFileMapping::whole(8, 5)), 102, 3, 5),
        ]);
        assert_eq!(store.pending_upload_count(), 0);
        assert!(store.has_no_pins());
        assert!(!store.local_payload_backend.is_evictable(101));
        assert!(!store.local_payload_backend.is_evictable(102));
        store.mark_uploaded(101).unwrap();
        store.mark_uploaded(102).unwrap();
        assert!(store.local_payload_backend.is_evictable(101));
        assert!(store.local_payload_backend.is_evictable(102));
    }

    #[test]
    fn upload_transition_failed_retry_preserves_the_existing_owner() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (store, mut rx) = temp_cached_store(&dir);
        store.put(101, b"payload", false).unwrap();
        store.submit_upload(1, 0, 101, 3);
        let op = try_recv_one(&store, &mut rx);
        store.mark_uploading(101).unwrap();
        store.mark_upload_failed(101).unwrap();
        assert!(store.requeue_upload(op.clone()));
        let op = try_recv_one(&store, &mut rx);
        drop(rx);
        let retry = PendingUpload {
            retry_count: 1,
            ..op.clone()
        };
        assert!(!store.requeue_upload(retry));
        store.submit_upload(1, 0, 101, 3); // Stale-upload fallback.
        store.submit_upload(1, 0, 101, 4); // Failed update restores the old owner.
        assert_eq!(store.snapshot_pending_uploads(), vec![op.clone()]);
        assert_eq!(store.pin_stripe(101).lock().objects.get(&101), Some(&1));
        assert_eq!(
            store.lifecycle_state(101),
            LocalPayloadLifecycleState::Dirty
        );
        assert_eq!(store.get_for_upload(101).as_deref(), Some(&b"payload"[..]));
        assert!(!store.local_payload_backend.is_evictable(101));
        store.mark_uploaded(101).unwrap();
        store.complete_upload(&op);
        assert!(store.local_payload_backend.is_evictable(101));
    }

    #[tokio::test]
    async fn submit_and_complete_tracks_pending_and_pin_state() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, mut rx) = temp_cached_store(&dir);

        cached_store.submit_upload(1, 0, 101, 1);
        let op = recv_one(&cached_store, &mut rx).await;

        assert!(cached_store.is_pinned(101));
        assert_eq!(cached_store.pending_upload_count(), 1);

        cached_store.complete_upload(&op);

        assert!(!cached_store.is_pinned(101));
        assert_eq!(cached_store.pending_upload_count(), 0);
        assert_eq!(
            cached_store.retired_uploads(),
            HashMap::from([(1, vec![101])])
        );
        assert_eq!(
            cached_store.take_retired_upload_sweep(),
            HashMap::from([(1, vec![101])])
        );
        assert!(cached_store.take_retired_upload_sweep().is_empty());
        cached_store.requeue_retired_upload_sweep([1]);
        assert_eq!(cached_store.take_retired_upload_sweep().len(), 1);
        cached_store.forget_retired_uploads(1, &[101]);
        assert!(cached_store.retired_uploads().is_empty());
    }

    #[tokio::test]
    async fn cancel_clears_pending_and_pin_state() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, mut rx) = temp_cached_store(&dir);

        cached_store.submit_upload(7, 4096, 202, 3);
        let op = recv_one(&cached_store, &mut rx).await;
        cached_store.cancel_upload(&op);

        assert!(!cached_store.is_pinned(202));
        assert_eq!(cached_store.pending_upload_count(), 0);
        assert!(cached_store.snapshot_pending_uploads().is_empty());
        assert_eq!(
            cached_store.retired_uploads(),
            HashMap::from([(7, vec![202])])
        );
    }

    #[tokio::test]
    async fn requeue_preserves_pending_depth() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, mut rx) = temp_cached_store(&dir);

        cached_store.submit_upload(9, 8192, 303, 4);
        let op = recv_one(&cached_store, &mut rx).await;
        assert!(cached_store.requeue_upload(op.clone()));
        let requeued = recv_one(&cached_store, &mut rx).await;

        assert_eq!(requeued.object_id, 303);
        assert_eq!(cached_store.pending_upload_count(), 1);
        assert!(cached_store.is_pinned(303));
    }

    #[tokio::test]
    async fn submit_uploads_batch_links_payloads_into_upload_stage() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, mut rx) = temp_cached_store(&dir);
        let put = LocalPayloadPut {
            object_id: 404,
            data: bytes::Bytes::from_static(b"batch-staged-payload"),
            evictable: false,
        };
        cached_store
            .put_batch(std::slice::from_ref(&put))
            .expect("persist payload batch");

        cached_store.submit_uploads_batch(&[(
            7,
            1024,
            Some(ObjectFileMapping::whole(1024, put.data.len() as u64)),
            put.object_id,
            3,
            put.data.len() as u64,
        )]);
        let op = recv_one(&cached_store, &mut rx).await;

        assert_eq!(op.object_id, put.object_id);
        assert_eq!(
            cached_store.get_staged_for_upload(put.object_id).as_deref(),
            Some(&b"batch-staged-payload"[..])
        );
    }

    #[test]
    fn upload_stage_roundtrip_through_cached_store_api() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx) = temp_cached_store(&dir);
        let put = LocalPayloadPut {
            object_id: 404,
            data: bytes::Bytes::from_static(b"staged-payload"),
            evictable: false,
        };
        cached_store
            .put_batch(std::slice::from_ref(&put))
            .expect("persist payload batch");

        cached_store
            .link_upload_stage_batch(&[put.object_id])
            .expect("link upload stage batch");

        assert_eq!(
            cached_store.get_staged_for_upload(put.object_id).as_deref(),
            Some(&b"staged-payload"[..])
        );

        cached_store
            .remove_staged_upload(put.object_id)
            .expect("remove upload stage");

        assert!(cached_store.get_staged_for_upload(put.object_id).is_none());
    }

    #[test]
    fn empty_hot_replacement_retires_old_bytes() {
        let mut state = UploadHotState::new(4);
        state.insert(1, Bytes::from_static(b"aa"));
        state.insert(2, Bytes::from_static(b"bb"));
        state.insert(1, Bytes::new());
        assert!(state.get(1).is_none());
        assert_eq!(state.get(2).as_deref(), Some(&b"bb"[..]));
        assert_eq!(state.total_bytes, 2);
    }

    #[test]
    fn oversized_hot_item_preserves_unrelated_entries() {
        let mut state = UploadHotState::new(4);
        state.insert(1, Bytes::from_static(b"aa"));
        state.insert(2, Bytes::from_static(b"bb"));
        state.insert(3, Bytes::from_static(b"large"));
        assert_eq!(state.get(1).as_deref(), Some(&b"aa"[..]));
        assert_eq!(state.get(2).as_deref(), Some(&b"bb"[..]));
        assert!(state.get(3).is_none());
        assert_eq!(state.total_bytes, 4);
        state.insert(2, Bytes::from_static(b"large"));
        assert!(state.get(2).is_none());
        assert_eq!(state.total_bytes, 2);
    }

    #[test]
    fn page_rounding_overflow_rejects_write_before_allocation() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (store, _rx) = temp_cached_store(&dir);
        let mut writer = store.open_writer_slice(writer_config());
        assert!(matches!(
            writer.write_at(usize::MAX as u64 - 1, b"x"),
            Err(CachedStoreWriterError::OffsetTooLarge)
        ));
        assert_eq!(writer.dirty_bytes(), 0);
    }

    #[test]
    fn hot_upload_buffer_evicts_oldest_entries_over_budget() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let backend =
            open_local_payload_backend(dir.path(), "00000000-0000-0000-0000-000000000001")
                .expect("open backend")
                .backend;
        let (cached_store, _rx) = CachedStore::open(
            CachedStoreConfig::new(dir.path()).with_upload_hot_bytes(8),
            backend,
        )
        .expect("open cached store");

        cached_store.cache_hot_upload_batch(&[
            LocalPayloadPut {
                object_id: 1,
                data: Bytes::from_static(b"aaaa"),
                evictable: false,
            },
            LocalPayloadPut {
                object_id: 2,
                data: Bytes::from_static(b"bbbb"),
                evictable: false,
            },
            LocalPayloadPut {
                object_id: 3,
                data: Bytes::from_static(b"cccc"),
                evictable: false,
            },
        ]);

        assert!(cached_store.get_hot_upload(1).is_none());
        assert_eq!(
            cached_store.get_hot_upload(2).as_deref(),
            Some(&b"bbbb"[..])
        );
        assert_eq!(
            cached_store.get_hot_upload(3).as_deref(),
            Some(&b"cccc"[..])
        );
    }

    #[test]
    fn hot_upload_batch_skips_work_when_disabled() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let backend =
            open_local_payload_backend(dir.path(), "00000000-0000-0000-0000-000000000001")
                .expect("open backend")
                .backend;
        let (cached_store, _rx) = CachedStore::open(
            CachedStoreConfig::new(dir.path()).with_upload_hot_bytes(0),
            backend,
        )
        .expect("open cached store");

        cached_store.cache_hot_upload_batch(&[LocalPayloadPut {
            object_id: 1,
            data: Bytes::from_static(b"aaaa"),
            evictable: false,
        }]);

        assert!(cached_store.get_hot_upload(1).is_none());
    }

    #[test]
    fn hot_upload_buffer_remove_leaves_lru_entry_stale_without_affecting_accounting() {
        let mut state = UploadHotState::new(64);

        state.insert(1, Bytes::from_static(b"aaaa"));
        state.insert(1, Bytes::from_static(b"bbbb"));
        state.insert(2, Bytes::from_static(b"cccc"));
        assert_eq!(state.order.len(), 3);

        state.remove(1);

        assert!(state.get(1).is_none());
        assert_eq!(state.entries.len(), 1);
        assert_eq!(state.total_bytes, 4);
        assert_eq!(state.order.len(), 3);
    }

    #[test]
    fn hot_upload_buffer_repeated_remove_leaves_stale_lru_entries_but_evicts_correctly() {
        let mut state = UploadHotState::new(8);

        for object_id in 1..=3 {
            state.insert(object_id, Bytes::from_static(b"aaaa"));
            state.remove(object_id);
        }

        assert_eq!(state.entries.len(), 0);
        assert_eq!(state.total_bytes, 0);
        assert_eq!(state.order.len(), 3);

        state.insert(4, Bytes::from_static(b"bbbb"));
        state.insert(5, Bytes::from_static(b"cccc"));
        state.insert(6, Bytes::from_static(b"dddd"));

        assert!(state.get(4).is_none());
        assert_eq!(state.get(5).as_deref(), Some(&b"cccc"[..]));
        assert_eq!(state.get(6).as_deref(), Some(&b"dddd"[..]));
        assert_eq!(state.total_bytes, 8);
    }

    #[test]
    fn hot_upload_buffer_repeated_remove_bounds_stale_lru_entries() {
        let mut state = UploadHotState::new(1024);

        for object_id in 1..=128 {
            state.insert(object_id, Bytes::from_static(b"aaaa"));
            state.remove(object_id);
        }

        assert_eq!(state.entries.len(), 0);
        assert_eq!(state.total_bytes, 0);
        assert!(state.order.len() <= UploadHotState::MIN_STALE_COMPACT_ENTRIES);
    }

    #[test]
    fn pressure_maintenance_does_not_evict_pinned_uploaded_blocks() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx, backend) = temp_cached_store_with_budget(&dir, 100);

        cached_store.put(20, &[0x01; 30], true).expect("put 20");
        cached_store.put(21, &[0x02; 30], true).expect("put 21");
        cached_store.put(22, &[0x03; 30], true).expect("put 22");
        cached_store.put(23, &[0x04; 5], true).expect("put 23");
        cached_store.pin(20);

        backend
            .run_budget_pressure_maintenance_for_test()
            .expect("run pressure maintenance");

        assert!(
            cached_store.contains(20),
            "pinned uploaded payload object must survive pressure maintenance"
        );
    }

    #[test]
    fn double_pin_requires_double_unpin_before_eviction_can_resume() {
        let dir = studiofs_test_support::workspace_target_tempdir("test-");
        let (cached_store, _rx, backend) = temp_cached_store_with_budget(&dir, 100);

        cached_store.put(20, &[0x01; 30], true).expect("put 20");
        cached_store.put(21, &[0x02; 30], true).expect("put 21");
        cached_store.put(22, &[0x03; 30], true).expect("put 22");
        cached_store.put(23, &[0x04; 5], true).expect("put 23");

        cached_store.pin(20);
        cached_store.pin(20);
        cached_store.unpin(20);

        backend
            .run_budget_pressure_maintenance_for_test()
            .expect("run pressure maintenance");

        assert!(
            cached_store.contains(20),
            "single unpin must not release an object that still has another pin"
        );

        cached_store.unpin(20);
        assert!(
            cached_store.is_evictable(20),
            "object should become evictable again after the final unpin"
        );
        cached_store.put(24, &[0x05; 30], true).expect("put 24");
        backend
            .run_budget_pressure_maintenance_for_test()
            .expect("run pressure maintenance after final unpin");

        assert!(
            !cached_store.contains(20),
            "object becomes evictable again after the final unpin"
        );
    }
}
