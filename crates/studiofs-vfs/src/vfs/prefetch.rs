use super::file_session::ReadAheadToken;
use super::{
    AccessPolicy, Ino, JoinSet, MetaError, Ordering, ReadRequestContext, ReadStreamKey, Semaphore,
    StudioVfs, VecDeque,
};
use crate::readahead::SiblingReservation;
use std::collections::HashSet;
use std::sync::Arc;
use tokio::sync::mpsc::Receiver;
use tracing::{info, warn};

pub(super) const PREFETCH_INGRESS_CAPACITY: usize = 256;
pub(super) const MAX_PREFETCH_PENDING_HINTS: usize = 8192;

#[derive(Debug)]
pub(super) enum PrefetchWorkItem {
    /// Required by an explicitly authorized restore, independent of read-ahead relevance.
    RestorePayload(u64),
    ReadHint {
        ino: Ino,
        stream_id: u64,
        first_block: u32,
        last_block: u32,
        policy: AccessPolicy,
        owner_token: Option<ReadAheadToken>,
    },
    Batch(PrefetchBatch),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PrefetchHintRange {
    first_block: u32,
    last_block: u32,
}

pub(super) enum PrefetchHintUpdate {
    Suppress,
    Store(PrefetchHintRange),
}

impl PrefetchHintRange {
    pub(super) fn from_blocks_needed(blocks_needed: &[(u32, usize, usize)]) -> Option<Self> {
        let first_block = blocks_needed.first().map(|entry| entry.0)?;
        let last_block = blocks_needed.last().map(|entry| entry.0)?;
        Some(Self {
            first_block,
            last_block,
        })
    }

    pub(super) fn as_stored(self) -> (u32, u32) {
        (self.first_block, self.last_block)
    }

    pub(super) fn update_against(self, previous: Option<(u32, u32)>) -> PrefetchHintUpdate {
        let Some((prev_first, prev_last)) = previous else {
            return PrefetchHintUpdate::Store(self);
        };
        if self.first_block >= prev_first && self.last_block <= prev_last {
            return PrefetchHintUpdate::Suppress;
        }
        if self.first_block <= prev_last.saturating_add(1)
            && prev_first <= self.last_block.saturating_add(1)
        {
            return PrefetchHintUpdate::Store(Self {
                first_block: prev_first.min(self.first_block),
                last_block: prev_last.max(self.last_block),
            });
        }
        PrefetchHintUpdate::Store(self)
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct PrefetchReadContext {
    pub(super) size: u64,
    pub(super) pending_content_epoch: Option<u64>,
}

impl PrefetchReadContext {
    pub(super) fn eof_block(&self, block_size: u32) -> Option<u32> {
        if self.size == 0 {
            None
        } else {
            Some(((self.size.saturating_sub(1)) / block_size.max(1) as u64) as u32)
        }
    }
}

struct PrefetchBatchBuilder<'a> {
    vfs: &'a StudioVfs,
    ino: Ino,
    stream_id: u64,
    first_block: u32,
    last_block: u32,
    policy: AccessPolicy,
    owner_token: Option<ReadAheadToken>,
}

impl<'a> PrefetchBatchBuilder<'a> {
    fn new(
        vfs: &'a StudioVfs,
        ino: Ino,
        stream_id: u64,
        first_block: u32,
        last_block: u32,
        policy: AccessPolicy,
        owner_token: Option<ReadAheadToken>,
    ) -> Self {
        Self {
            vfs,
            ino,
            stream_id,
            first_block,
            last_block,
            policy,
            owner_token,
        }
    }

    fn plan_batches(&self) -> Vec<PrefetchBatch> {
        if self.vfs.shutdown_requested()
            || !self.policy.prefetch_enabled
            || self.vfs.readahead.width == 0
        {
            return Vec::new();
        }
        let Some(read_context) = self.resolve_read_context() else {
            return Vec::new();
        };
        let (to_prefetch, siblings) = self.record_prefetch_sources();
        if self
            .vfs
            .fetch_scheduler
            .recent_send_error(self.vfs.prefetch_pause_on_neterr)
        {
            return Vec::new();
        }
        let primary_blocks = Self::primary_blocks_within_eof(
            to_prefetch,
            read_context.eof_block(self.vfs.block_size),
        );
        let mut planned = Vec::new();
        if !primary_blocks.is_empty() {
            planned.push(
                PrefetchBatch::new(self.ino, primary_blocks, Some(read_context))
                    .with_owner_token(self.owner_token),
            );
        }
        self.append_sibling_batches(&mut planned, siblings);
        planned
    }

    fn resolve_read_context(&self) -> Option<PrefetchReadContext> {
        match self.vfs.sync_meta().get_attr(self.ino) {
            Ok(attr) => Some(self.vfs.prefetch_read_context_from_attr(self.ino, &attr)),
            Err(MetaError::InodeNotFound(_)) => {
                self.clear_stale_stream_state();
                None
            }
            Err(_) => None,
        }
    }

    fn clear_stale_stream_state(&self) {
        self.vfs.readahead.evict(self.ino);
        self.vfs
            .state
            .read
            .clear_prefetch_hint(self.ino, self.stream_id);
    }

    fn record_prefetch_sources(&self) -> (Vec<u32>, Vec<SiblingReservation>) {
        let to_prefetch = self.vfs.readahead.record_read_for_stream(
            ReadStreamKey {
                ino: self.ino,
                stream_id: self.stream_id,
            },
            self.first_block,
            self.last_block,
            self.policy.readahead_policy(),
        );
        if let Some(path) = self.vfs.debug_pending_target_path(self.ino) {
            info!(
                ino = self.ino,
                path = %path,
                stream_id = self.stream_id,
                access_class = self.policy.class.as_str(),
                hint_first_block = self.first_block,
                hint_last_block = self.last_block,
                planned_prefetch_blocks = to_prefetch.len(),
                first_prefetch_block = to_prefetch.first().copied().unwrap_or(u32::MAX),
                last_prefetch_block = to_prefetch.last().copied().unwrap_or(u32::MAX),
                "debug target prefetch plan"
            );
        }
        let siblings = self
            .vfs
            .dir_prefetch
            .reserve(self.ino, self.vfs.dir_prefetch_max_batch);
        (to_prefetch, siblings)
    }

    fn primary_blocks_within_eof(to_prefetch: Vec<u32>, eof_block: Option<u32>) -> Vec<u32> {
        let mut primary_blocks = Vec::new();
        for object_idx in to_prefetch {
            if let Some(max_block) = eof_block
                && object_idx > max_block
            {
                continue;
            }
            primary_blocks.push(object_idx);
        }
        primary_blocks
    }

    fn append_sibling_batches(
        &self,
        planned: &mut Vec<PrefetchBatch>,
        siblings: Vec<SiblingReservation>,
    ) {
        for sibling in siblings {
            let mut batch =
                PrefetchBatch::single(sibling.ino, 0, None).with_owner_token(self.owner_token);
            batch.sibling = Some(sibling);
            planned.push(batch);
        }
    }
}

#[derive(Debug)]
pub(super) struct PrefetchBatch {
    pub(super) ino: Ino,
    pub(super) block_indices: Vec<u32>,
    pub(super) read_context: Option<PrefetchReadContext>,
    pub(super) owner_token: Option<ReadAheadToken>,
    pub(super) sibling: Option<SiblingReservation>,
}

impl PrefetchBatch {
    pub(super) fn single(
        ino: Ino,
        object_idx: u32,
        read_context: Option<PrefetchReadContext>,
    ) -> Self {
        Self {
            ino,
            block_indices: vec![object_idx],
            read_context,
            owner_token: None,
            sibling: None,
        }
    }

    fn block_count(&self) -> usize {
        self.block_indices.len()
    }

    fn is_empty(&self) -> bool {
        self.block_indices.is_empty()
    }

    pub(super) fn new(
        ino: Ino,
        block_indices: Vec<u32>,
        read_context: Option<PrefetchReadContext>,
    ) -> Self {
        Self {
            ino,
            block_indices,
            read_context,
            owner_token: None,
            sibling: None,
        }
    }

    pub(super) fn with_owner_token(mut self, owner_token: Option<ReadAheadToken>) -> Self {
        self.owner_token = owner_token;
        self
    }
}

pub(super) struct PrefetchWorker {
    vfs: Arc<StudioVfs>,
    prefetch_rx: Receiver<PrefetchWorkItem>,
    prefetch_sem: Arc<Semaphore>,
    pending_queue: VecDeque<PrefetchBatch>,
    pending_set: HashSet<(Ino, u32)>,
    inflight: JoinSet<()>,
}

impl PrefetchWorker {
    pub(super) fn new(vfs: Arc<StudioVfs>, prefetch_rx: Receiver<PrefetchWorkItem>) -> Self {
        let prefetch_limit = vfs.prefetch_concurrency.max(1);
        Self {
            vfs,
            prefetch_rx,
            prefetch_sem: Arc::new(Semaphore::new(prefetch_limit)),
            pending_queue: VecDeque::new(),
            pending_set: HashSet::new(),
            inflight: JoinSet::new(),
        }
    }

    pub(super) async fn run(mut self) {
        loop {
            self.launch_queued_batches();

            tokio::select! {
                _ = self.vfs.state.shutdown.shutdown_notify.notified() => {
                    self.shutdown().await;
                    break;
                }
                Some(work_item) = self.prefetch_rx.recv(), if self.inflight.len() < self.vfs.prefetch_concurrency.max(1) => {
                    self.enqueue_work_item(work_item);
                }
                joined = self.inflight.join_next(), if !self.inflight.is_empty() => {
                    if joined.is_none() {
                        break;
                    }
                }
            }
        }
    }

    fn launch_queued_batches(&mut self) {
        while !self.pending_queue.is_empty() {
            if self.vfs.shutdown_requested() {
                self.clear_pending_queue();
                break;
            }
            let permit = match self.prefetch_sem.clone().try_acquire_owned() {
                Ok(permit) => permit,
                Err(_) => break,
            };
            let mut batch = self.pending_queue.pop_front().expect("batch exists");
            let ino = batch.ino;
            for object_idx in &batch.block_indices {
                self.pending_set.remove(&(ino, *object_idx));
            }
            self.update_queue_depth_metric();
            if batch
                .owner_token
                .is_some_and(|token| !self.vfs.read_ahead_token_is_current(token))
            {
                self.vfs
                    .state
                    .metrics
                    .readahead_dropped_blocks
                    .fetch_add(batch.block_indices.len() as u64, Ordering::Relaxed);
                continue;
            }

            batch.block_indices.retain(|&object_idx| {
                let started = self.vfs.readahead.start_prefetch(ino, object_idx);
                if !started {
                    self.vfs
                        .state
                        .metrics
                        .readahead_dropped_blocks
                        .fetch_add(1, Ordering::Relaxed);
                }
                started
            });
            if batch.is_empty() {
                continue;
            }

            let vfs = self.vfs.clone();
            self.inflight.spawn(async move {
                let _permit = permit;
                vfs.read_prefetch_batch(batch).await;
            });
        }
    }

    fn enqueue_work_item(&mut self, work_item: PrefetchWorkItem) {
        if self.vfs.shutdown_requested() {
            return;
        }

        let planned = match work_item {
            PrefetchWorkItem::RestorePayload(object_id) => {
                // Ingress is bounded by the same owned workers and semaphore as read-ahead.
                // Dropping is safe: restore answers EAGAIN and its retry re-enqueues the fetch.
                let Ok(permit) = self.prefetch_sem.clone().try_acquire_owned() else {
                    return;
                };
                let vfs = self.vfs.clone();
                self.inflight.spawn(async move {
                    let _permit = permit;
                    let keys = super::format_object_fragment_keys(&vfs.data_prefix, object_id);
                    // Serves an explicit user restore, so speculative read-ahead skips do not apply.
                    if let Err(error) = vfs.fetch_scheduler.fetch_block(object_id, &keys).await
                        && !vfs.shutdown_requested()
                    {
                        warn!(
                            object_id,
                            error = %error,
                            "restore payload background fetch failed"
                        );
                    }
                });
                return;
            }
            PrefetchWorkItem::ReadHint {
                ino,
                stream_id,
                first_block,
                last_block,
                policy,
                owner_token,
            } => {
                if owner_token.is_some_and(|token| !self.vfs.read_ahead_token_is_current(token)) {
                    Vec::new()
                } else {
                    self.vfs.plan_prefetch_batches_from_hint_with_owner(
                        ino,
                        stream_id,
                        first_block,
                        last_block,
                        policy,
                        owner_token,
                    )
                }
            }
            PrefetchWorkItem::Batch(batch) => vec![batch],
        };

        for mut batch in planned {
            let ino = batch.ino;
            let original_blocks = batch.block_indices.len() as u64;
            let mut overflow_blocks = 0u64;
            batch.block_indices.retain(|object_idx| {
                let key = (ino, *object_idx);
                if self.pending_set.contains(&key) {
                    return false;
                }
                if self.pending_set.len() >= MAX_PREFETCH_PENDING_HINTS {
                    overflow_blocks = overflow_blocks.saturating_add(1);
                    return false;
                }
                self.pending_set.insert(key)
            });
            let queued_blocks = batch.block_indices.len() as u64;
            let suppressed_blocks = original_blocks
                .saturating_sub(queued_blocks)
                .saturating_sub(overflow_blocks);
            self.vfs
                .state
                .metrics
                .readahead_dropped_blocks
                .fetch_add(suppressed_blocks, Ordering::Relaxed);
            self.vfs
                .state
                .metrics
                .prefetch_ingress_dropped_blocks
                .fetch_add(overflow_blocks, Ordering::Relaxed);
            if !batch.is_empty() {
                self.vfs
                    .state
                    .metrics
                    .readahead_scheduled_blocks
                    .fetch_add(queued_blocks, Ordering::Relaxed);
                self.pending_queue.push_back(batch);
            }
        }
        self.update_queue_depth_metric();
    }

    fn clear_pending_queue(&mut self) {
        self.pending_queue.clear();
        self.pending_set.clear();
        self.update_queue_depth_metric();
    }

    fn update_queue_depth_metric(&self) {
        self.vfs.state.metrics.prefetch_queue_depth.store(
            self.pending_queue
                .iter()
                .map(|queued| queued.block_count() as u64)
                .sum(),
            Ordering::Relaxed,
        );
    }

    async fn shutdown(&mut self) {
        self.clear_pending_queue();
        self.inflight.abort_all();
        while self.inflight.join_next().await.is_some() {}
    }
}

impl StudioVfs {
    pub(super) fn try_enqueue_prefetch_work_item(&self, work_item: PrefetchWorkItem) -> bool {
        match self.prefetch_tx.try_send(work_item) {
            Ok(()) => true,
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                self.state
                    .metrics
                    .prefetch_ingress_dropped_hints
                    .fetch_add(1, Ordering::Relaxed);
                false
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => false,
        }
    }

    pub(super) fn prefetch_ingress_depth(&self) -> u64 {
        self.prefetch_tx
            .max_capacity()
            .saturating_sub(self.prefetch_tx.capacity()) as u64
    }

    pub(super) fn prefetch_read_context_from_attr(
        &self,
        ino: Ino,
        attr: &super::InodeAttr,
    ) -> PrefetchReadContext {
        ReadRequestContext::from_attr(self, ino, attr.clone()).prefetch_context()
    }

    pub(super) fn contiguous_prefetch_block_ranges(
        block_indices: &mut Vec<u32>,
    ) -> Vec<(u32, u32)> {
        block_indices.sort_unstable();
        block_indices.dedup();

        let mut ranges = Vec::new();
        let Some(mut range_start) = block_indices.first().copied() else {
            return ranges;
        };
        let mut range_end = range_start;
        for &object_idx in block_indices.iter().skip(1) {
            if range_end.checked_add(1) == Some(object_idx) {
                range_end = object_idx;
            } else {
                ranges.push((range_start, range_end));
                range_start = object_idx;
                range_end = object_idx;
            }
        }
        ranges.push((range_start, range_end));
        ranges
    }

    pub(super) fn enqueue_prefetch_hint(
        &self,
        ino: Ino,
        stream_id: u64,
        policy: AccessPolicy,
        blocks_needed: &[(u32, usize, usize)],
        owner_token: Option<ReadAheadToken>,
    ) {
        if self.shutdown_requested() || blocks_needed.is_empty() {
            return;
        }
        if !policy.prefetch_enabled {
            self.state.read.clear_prefetch_hint(ino, stream_id);
            return;
        }
        let Some(range) = PrefetchHintRange::from_blocks_needed(blocks_needed) else {
            return;
        };
        let update = self
            .state
            .read
            .record_prefetch_hint_range(ino, stream_id, range);
        if let Some(path) = self.debug_pending_target_path(ino) {
            let (effective_first_block, effective_last_block, suppressed) = match &update {
                PrefetchHintUpdate::Suppress => (range.first_block, range.last_block, true),
                PrefetchHintUpdate::Store(stored) => (stored.first_block, stored.last_block, false),
            };
            info!(
                ino,
                path = %path,
                stream_id,
                access_class = policy.class.as_str(),
                prefetch_enabled = policy.prefetch_enabled,
                requested_first_block = range.first_block,
                requested_last_block = range.last_block,
                effective_first_block,
                effective_last_block,
                suppressed,
                "debug target prefetch hint"
            );
        }
        let PrefetchHintUpdate::Store(_) = update else {
            self.state
                .metrics
                .prefetch_ingress_coalesced_hints
                .fetch_add(1, Ordering::Relaxed);
            return;
        };
        // The stored range is only for duplicate suppression. Feed the actual
        // current read range to readahead so the sequential detector sees
        // forward progress instead of a repeatedly merged historical span.
        let admitted = self.try_enqueue_prefetch_work_item(PrefetchWorkItem::ReadHint {
            ino,
            stream_id,
            first_block: range.first_block,
            last_block: range.last_block,
            policy,
            owner_token,
        });
        if !admitted {
            self.state.read.clear_prefetch_hint(ino, stream_id);
        }
    }

    pub(super) fn plan_prefetch_batches_from_hint_with_owner(
        &self,
        ino: Ino,
        stream_id: u64,
        first_block: u32,
        last_block: u32,
        policy: AccessPolicy,
        owner_token: Option<ReadAheadToken>,
    ) -> Vec<PrefetchBatch> {
        let planned = PrefetchBatchBuilder::new(
            self,
            ino,
            stream_id,
            first_block,
            last_block,
            policy,
            owner_token,
        )
        .plan_batches();
        if owner_token.is_some_and(|token| !self.read_ahead_token_is_current(token)) {
            self.clear_access_tracking_for_stream(ino, stream_id);
            Vec::new()
        } else {
            planned
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::*;
    use super::{MAX_PREFETCH_PENDING_HINTS, PREFETCH_INGRESS_CAPACITY};
    use std::sync::Arc;
    use studiofs_meta::schema::{CURRENT_FORMAT_VERSION, FormatInfo, MetadataConfig};
    use studiofs_meta::{MetaFormat, RedbMetaEngine};
    use tempfile::TempDir;
    use tokio::runtime::Runtime;

    fn test_format_info(volume_suffix: &str) -> FormatInfo {
        let volume_name = format!("prefetch-{volume_suffix}-{}", std::process::id());
        FormatInfo {
            format_version: CURRENT_FORMAT_VERSION,
            name: volume_name.clone(),
            uuid: format!("prefetch-uuid-{volume_suffix}"),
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
            VfsConfig::default()
                .try_into()
                .expect("default VFS config should validate"),
        )
        .expect("create vfs");
        (rt, vfs, meta)
    }

    #[test]
    fn contiguous_prefetch_block_ranges_sort_and_split_sparse_batches() {
        let mut blocks = vec![9, 1, 3, 2, 8, 7, 7];

        let ranges = StudioVfs::contiguous_prefetch_block_ranges(&mut blocks);

        assert_eq!(blocks, vec![1, 2, 3, 7, 8, 9]);
        assert_eq!(ranges, vec![(1, 3), (7, 9)]);
    }

    #[test]
    fn enqueue_prefetch_hint_merges_adjacent_ranges_and_suppresses_covered_ranges() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "prefetch-hint-range-merge");
        let ino = 9_301;
        let stream_id = 77;
        let policy = AccessPolicy::from_class(AccessClass::SequentialMediaRead, vfs.access_tracker);

        vfs.enqueue_prefetch_hint(ino, stream_id, policy, &[(2, 0, 1), (3, 0, 1)], None);
        assert_eq!(
            vfs.state
                .read
                .prefetch_last_hint
                .lock()
                .get(&(ino, stream_id)),
            Some(&(2, 3))
        );

        vfs.enqueue_prefetch_hint(ino, stream_id, policy, &[(4, 0, 1)], None);
        assert_eq!(
            vfs.state
                .read
                .prefetch_last_hint
                .lock()
                .get(&(ino, stream_id)),
            Some(&(2, 4))
        );

        vfs.enqueue_prefetch_hint(ino, stream_id, policy, &[(3, 0, 1)], None);
        assert_eq!(
            vfs.state
                .read
                .prefetch_last_hint
                .lock()
                .get(&(ino, stream_id)),
            Some(&(2, 4))
        );
    }

    #[test]
    fn stale_handle_hint_cannot_recreate_readahead_stream_after_kernel_switch() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "prefetch-stale-owner-hint");
        let attr = vfs
            .create(ROOT_INO, b"stale-hint.bin", 1000, 1000, 0o644)
            .expect("create file");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDONLY, false)
            .expect("open file");
        let open_file = vfs.get_open_file(fh).expect("tracked handle");
        let owner_token = open_file
            .vfs_read_ahead_token()
            .expect("VFS-owned handle token");
        let stream_id = open_file.stream_id();
        let key = ReadStreamKey {
            ino: attr.ino,
            stream_id,
        };
        assert!(vfs.set_read_ahead_owner(fh, ReadAheadOwner::Kernel));

        let (_tx, rx) = tokio::sync::mpsc::channel(PREFETCH_INGRESS_CAPACITY);
        let mut worker = PrefetchWorker::new(Arc::clone(&vfs), rx);
        worker.enqueue_work_item(PrefetchWorkItem::ReadHint {
            ino: attr.ino,
            stream_id,
            first_block: 0,
            last_block: 0,
            policy: AccessPolicy::from_class(AccessClass::SequentialMediaRead, vfs.access_tracker),
            owner_token: Some(owner_token),
        });

        assert!(worker.pending_queue.is_empty());
        assert!(
            !vfs.readahead.debug_has_stream(key),
            "stale queued hint must be rejected before access state is recreated"
        );
    }

    #[test]
    fn kernel_switch_during_hint_planning_clears_recreated_stream() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "prefetch-owner-switch-planning");
        let attr = vfs
            .create(ROOT_INO, b"planning-race.bin", 1000, 1000, 0o644)
            .expect("create file");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDONLY, false)
            .expect("open file");
        let open_file = vfs.get_open_file(fh).expect("tracked handle");
        let owner_token = open_file
            .vfs_read_ahead_token()
            .expect("VFS-owned handle token");
        let stream_id = open_file.stream_id();
        let key = ReadStreamKey {
            ino: attr.ino,
            stream_id,
        };
        assert!(vfs.read_ahead_token_is_current(owner_token));

        // Models the switch after enqueue admission but immediately before
        // the planner records/recreates adaptive stream state.
        assert!(vfs.set_read_ahead_owner(fh, ReadAheadOwner::Kernel));
        let planned = vfs.plan_prefetch_batches_from_hint_with_owner(
            attr.ino,
            stream_id,
            0,
            0,
            AccessPolicy::from_class(AccessClass::SequentialMediaRead, vfs.access_tracker),
            Some(owner_token),
        );

        assert!(planned.is_empty());
        assert!(
            !vfs.readahead.debug_has_stream(key),
            "post-planning validation must clear stream state recreated after the owner switch"
        );
    }

    #[test]
    fn plan_prefetch_batches_from_hint_clears_stale_hint_for_missing_inode() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "prefetch-reader-missing-inode");
        let ino = 9_302;
        let stream_id = 88;
        let key = ReadStreamKey { ino, stream_id };
        let policy = AccessPolicy::from_class(AccessClass::SequentialMediaRead, vfs.access_tracker);

        let _ = vfs
            .readahead
            .record_read_for_stream(key, 0, 0, policy.readahead_policy());
        vfs.state
            .read
            .prefetch_last_hint
            .lock()
            .insert((ino, stream_id), (0, 2));
        assert!(vfs.readahead.debug_has_stream(key));

        let planned =
            vfs.plan_prefetch_batches_from_hint_with_owner(ino, stream_id, 0, 2, policy, None);

        assert!(planned.is_empty());
        assert!(
            !vfs.state
                .read
                .prefetch_last_hint
                .lock()
                .contains_key(&(ino, stream_id))
        );
        assert!(!vfs.readahead.debug_has_stream(key));
    }

    #[test]
    fn plan_prefetch_batches_from_hint_yields_primary_batch_for_sequential_read() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "prefetch-reader-primary-batch");

        let created = vfs
            .create(ROOT_INO, b"prefetch-budget-caps.bin", 1000, 1000, 0o644)
            .expect("create file");
        let stream_id = 123;
        let key = ReadStreamKey {
            ino: created.ino,
            stream_id,
        };
        let policy = AccessPolicy::from_class(AccessClass::SequentialMediaRead, vfs.access_tracker);

        let _ = vfs
            .readahead
            .record_read_for_stream(key, 0, 0, policy.readahead_policy());
        let planned = vfs.plan_prefetch_batches_from_hint_with_owner(
            created.ino,
            stream_id,
            1,
            1,
            policy,
            None,
        );

        assert_eq!(
            planned.len(),
            1,
            "sequential reads should still yield one primary batch"
        );
        assert!(
            planned[0].block_indices.len() >= policy.readahead_min_prefetch as usize,
            "legacy reserve/cycle caps should not suppress sequential prefetch"
        );
    }

    #[test]
    fn plan_prefetch_batches_from_hint_yields_frame_sequence_batch_after_readdir() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "prefetch-frame-sequence-batch");

        let first = vfs
            .create(ROOT_INO, b"plate_0100.exr", 1000, 1000, 0o644)
            .expect("create first frame");
        let second = vfs
            .create(ROOT_INO, b"plate_0101.exr", 1000, 1000, 0o644)
            .expect("create second frame");
        let _notes = vfs
            .create(ROOT_INO, b"notes.txt", 1000, 1000, 0o644)
            .expect("create unrelated file");
        let _ = vfs.readdir(ROOT_INO).expect("readdir root");

        let stream_id = 456;
        let policy = AccessPolicy::from_class(AccessClass::SequentialMediaRead, vfs.access_tracker);
        let planned = vfs
            .plan_prefetch_batches_from_hint_with_owner(first.ino, stream_id, 0, 0, policy, None);

        assert_eq!(planned.len(), 1);
        assert_eq!(
            planned[0].ino, second.ino,
            "frame sequence reads should schedule the next frame through the existing batch path"
        );
        assert_eq!(planned[0].block_indices, vec![0]);
    }

    #[test]
    fn perf05_refresh_replaces_renamed_frames_and_retires_empty_listing() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "perf05-refresh");
        let [first, old, new] = [b"a01.exr", b"a02.exr", b"b01.exr"]
            .map(|name| vfs.create(ROOT_INO, name, 1000, 1000, 0o644).unwrap().ino);
        vfs.readdir(ROOT_INO).unwrap();
        let pending = vfs.dir_prefetch.reserve(first, 1);
        assert_eq!(pending[0].ino, old);
        vfs.rename(ROOT_INO, b"b01.exr", ROOT_INO, b"a02.exr", true)
            .unwrap();
        vfs.readdir(ROOT_INO).unwrap();
        drop(pending);
        assert_eq!(vfs.dir_prefetch.on_child_read(first), vec![new]);
        vfs.readdir(ROOT_INO).unwrap();
        vfs.unlink(ROOT_INO, b"a01.exr").unwrap();
        vfs.unlink(ROOT_INO, b"a02.exr").unwrap();
        vfs.readdir(ROOT_INO).unwrap();
        assert!(vfs.dir_prefetch.on_child_read(first).is_empty());
    }

    #[test]
    fn perf05_generic_empty_first_does_not_block_later_files() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "perf05-generic");
        let files = ["blank", "clip", "delta", "echo", "fox", "golf"].map(|name| {
            vfs.create(ROOT_INO, name.as_bytes(), 1000, 1000, 0o644)
                .unwrap()
                .ino
        });
        for ino in &files[1..] {
            rt.block_on(vfs.write(*ino, 0, b"data")).unwrap();
        }
        vfs.dir_prefetch.on_readdir(ROOT_INO, files.to_vec());
        assert_eq!(vfs.dir_prefetch_max_batch, 1);
        let policy = AccessPolicy::from_class(AccessClass::SequentialMediaRead, vfs.access_tracker);
        assert!(vfs.dir_prefetch.on_child_read(files[5]).is_empty());
        for (source, expected) in [(4, 0), (3, 1)] {
            let mut planned = vfs.plan_prefetch_batches_from_hint_with_owner(
                files[source],
                456,
                0,
                0,
                policy,
                None,
            );
            let batch = planned.pop().unwrap();
            assert_eq!(batch.ino, files[expected]);
            assert!(vfs.readahead.start_prefetch(batch.ino, 0));
            rt.block_on(vfs.read_prefetch_batch(batch));
        }
        assert!(vfs.dir_prefetch.on_child_read(files[2]).is_empty());
    }

    #[test]
    fn perf05_unlinked_sibling_is_consumed_until_refresh() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "perf05-unlink");
        let files = ["clip", "delta", "echo", "fox"].map(|name| {
            vfs.create(ROOT_INO, name.as_bytes(), 1000, 1000, 0o644)
                .unwrap()
                .ino
        });
        vfs.dir_prefetch.on_readdir(ROOT_INO, files.to_vec());
        vfs.dir_prefetch.on_child_read(files[3]);
        let mut batch = PrefetchBatch::single(files[0], 0, None);
        batch.sibling = vfs.dir_prefetch.reserve(files[2], 1).pop();
        assert_eq!(batch.sibling.as_ref().unwrap().ino, files[0]);
        vfs.unlink(ROOT_INO, b"clip").unwrap();
        assert!(vfs.readahead.start_prefetch(files[0], 0));
        rt.block_on(vfs.read_prefetch_batch(batch));
        assert!(vfs.dir_prefetch.on_child_read(files[1]).is_empty());
    }

    #[test]
    fn perf05_irrelevant_sibling_releases_inflight_block() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "perf05-relevant");
        let ino = vfs
            .create(ROOT_INO, b"clip", 1000, 1000, 0o644)
            .unwrap()
            .ino;
        vfs.dir_prefetch
            .on_readdir(ROOT_INO, vec![ino, 100, 101, 102]);
        vfs.dir_prefetch.on_child_read(100);
        let mut batch = PrefetchBatch::single(ino, 0, None);
        batch.sibling = vfs.dir_prefetch.reserve(101, 1).pop();
        assert_eq!(batch.sibling.as_ref().unwrap().ino, ino);
        assert!(vfs.readahead.start_prefetch(ino, 0));
        let head = vfs.readahead.width.max(1) + 1;
        vfs.readahead.record_read(ino, head, head);
        assert!(!vfs.readahead.is_prefetch_relevant(ino, 0));
        rt.block_on(vfs.read_prefetch_batch(batch));
        assert_eq!(vfs.dir_prefetch.on_child_read(102), vec![ino]);
        assert!(vfs.readahead.start_prefetch(ino, 0));
        vfs.readahead.finish_prefetch(ino, 0);
    }

    #[test]
    fn perf05_empty_sibling_retries_and_local_completion_suppresses_duplicates() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "perf05-local");
        let [first, second, third] = [b"a01.dpx", b"a02.dpx", b"a03.dpx"]
            .map(|name| vfs.create(ROOT_INO, name, 1000, 1000, 0o644).unwrap().ino);
        let policy = AccessPolicy::from_class(AccessClass::SequentialMediaRead, vfs.access_tracker);
        for populated in [false, true] {
            if populated {
                rt.block_on(vfs.write(third, 0, b"frame")).unwrap();
            }
            vfs.readdir(ROOT_INO).unwrap();
            let mut planned =
                vfs.plan_prefetch_batches_from_hint_with_owner(second, 456, 0, 0, policy, None);
            let batch = planned.pop().unwrap();
            assert_eq!(batch.ino, third);
            assert!(vfs.readahead.start_prefetch(third, 0));
            rt.block_on(vfs.read_prefetch_batch(batch));
            let expected = if populated { vec![] } else { vec![third] };
            assert_eq!(vfs.dir_prefetch.on_child_read(first), expected);
        }
    }

    #[test]
    fn perf05_cancelled_owner_releases_sibling_for_next_hint() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "perf05-owner");
        let frames = [b"a01.exr", b"a02.exr", b"a03.exr"]
            .map(|name| vfs.create(ROOT_INO, name, 1000, 1000, 0o644).unwrap().ino);
        vfs.readdir(ROOT_INO).unwrap();
        let fh = vfs.open_file(frames[1], OpenFlags::RDONLY, false).unwrap();
        let file = vfs.get_open_file(fh).unwrap();
        let (_tx, rx) = tokio::sync::mpsc::channel(1);
        let mut worker = PrefetchWorker::new(Arc::clone(&vfs), rx);
        worker.enqueue_work_item(PrefetchWorkItem::ReadHint {
            ino: frames[1],
            stream_id: file.stream_id(),
            first_block: 0,
            last_block: 0,
            policy: AccessPolicy::from_class(AccessClass::SequentialMediaRead, vfs.access_tracker),
            owner_token: Some(file.vfs_read_ahead_token().unwrap()),
        });
        assert_eq!(worker.pending_queue.front().unwrap().ino, frames[2]);
        assert!(vfs.set_read_ahead_owner(fh, ReadAheadOwner::Kernel));
        worker.launch_queued_batches();
        assert!(worker.pending_queue.is_empty());
        assert_eq!(
            vfs.dir_prefetch.on_child_read_limited(frames[0], 1),
            vec![frames[2]]
        );
    }

    #[test]
    fn prefetch_burst_deduplicates_pending_inode_blocks() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "prefetch-burst");
        let (tx, rx) = tokio::sync::mpsc::channel(PREFETCH_INGRESS_CAPACITY);
        let mut worker = PrefetchWorker::new(Arc::clone(&vfs), rx);
        let block_indices: Vec<_> = (0..1024).collect();
        let batch = PrefetchBatch::new(99, block_indices.clone(), None);

        tx.try_send(PrefetchWorkItem::Batch(PrefetchBatch::new(
            99,
            block_indices.clone(),
            None,
        )))
        .expect("prefetch burst should enter the worker channel");
        tx.try_send(PrefetchWorkItem::Batch(batch))
            .expect("duplicate prefetch burst should enter the worker channel");
        while let Ok(work_item) = worker.prefetch_rx.try_recv() {
            worker.enqueue_work_item(work_item);
        }

        assert_eq!(worker.pending_queue.len(), 1);
        assert_eq!(worker.pending_set.len(), block_indices.len());
        assert_eq!(
            worker.pending_queue[0].block_indices.len(),
            block_indices.len()
        );
        assert_eq!(
            vfs.state
                .metrics
                .prefetch_queue_depth
                .load(std::sync::atomic::Ordering::Relaxed),
            block_indices.len() as u64
        );
        assert_eq!(
            vfs.state
                .metrics
                .readahead_dropped_blocks
                .load(std::sync::atomic::Ordering::Relaxed),
            block_indices.len() as u64
        );
    }

    #[test]
    fn prefetch_pending_hints_are_bounded_and_overflow_is_observable() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "prefetch-bounded");
        let (_tx, rx) = tokio::sync::mpsc::channel(PREFETCH_INGRESS_CAPACITY);
        let mut worker = PrefetchWorker::new(Arc::clone(&vfs), rx);
        let block_indices: Vec<_> = (0..(MAX_PREFETCH_PENDING_HINTS as u32 + 3)).collect();

        worker.enqueue_work_item(PrefetchWorkItem::Batch(PrefetchBatch::new(
            99,
            block_indices,
            None,
        )));

        assert_eq!(worker.pending_set.len(), MAX_PREFETCH_PENDING_HINTS);
        assert_eq!(
            vfs.state
                .metrics
                .prefetch_ingress_dropped_hints
                .load(Ordering::Relaxed),
            0
        );
        assert_eq!(
            vfs.state
                .metrics
                .prefetch_ingress_dropped_blocks
                .load(Ordering::Relaxed),
            3,
            "overflow blocks should have a block-count metric"
        );
    }

    #[test]
    fn prefetch_ingress_drops_optional_work_when_channel_is_full() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, _meta) = make_unstarted_test_vfs(&tmp, "prefetch-ingress-bounded");
        let work_item = || PrefetchWorkItem::Batch(PrefetchBatch::single(99, 0, None));

        for _ in 0..PREFETCH_INGRESS_CAPACITY {
            assert!(vfs.try_enqueue_prefetch_work_item(work_item()));
        }
        assert!(!vfs.try_enqueue_prefetch_work_item(work_item()));
        assert_eq!(
            vfs.prefetch_ingress_depth(),
            PREFETCH_INGRESS_CAPACITY as u64
        );
        assert_eq!(
            vfs.state
                .metrics
                .prefetch_ingress_dropped_hints
                .load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            vfs.state
                .metrics
                .prefetch_ingress_dropped_blocks
                .load(Ordering::Relaxed),
            0
        );
    }
}
