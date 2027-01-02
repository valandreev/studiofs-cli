//! redb implementation of MetaEngine.
//!
//! Uses redb as the embedded ACID store for the local metadata view that serves
//! mounted foreground filesystem operations.

use crate::coherence::{InvalidationIntent, InvalidationJournal, PendingInvalidations};
use crate::engine::*;
use crate::snapshot_ports::{UploadedFragmentLedger, UploadedFragmentLedgerEntry};
use crate::types::*;
use redb::{
    Database, Durability, ReadOnlyDatabase, ReadTransaction, ReadableDatabase, ReadableTable,
    TableDefinition, WriteTransaction,
};
use std::borrow::{Borrow, Cow};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::ErrorKind;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Condvar, Mutex, MutexGuard, Once, RwLock, RwLockReadGuard, Weak,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tracing::{debug, warn};

pub(crate) mod layout;
pub use self::layout::RedbSnapshot;
use self::layout::*;

mod byos;
mod byos_publication;
mod fs_ops;
mod logical_usage;
mod path_snapshot;
#[cfg(test)]
pub(crate) mod retained;
#[cfg(not(test))]
mod retained;
pub(crate) use retained::{
    RetainedSettlement, SharedRetainedBaseGraph, SharedRetainedBaseIdentity,
    SharedRetainedFileState, UnackedChildPurges,
};

impl From<redb::StorageError> for MetaError {
    fn from(error: redb::StorageError) -> Self {
        Self::Storage(error.to_string())
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RedbRowReadScan {
    RemoveAttrAuxXattrs,
    RemoveAttrBaseXattrs,
    RemoveAttrBaseAclRules,
    RemoveAttrServingAclRules,
    PendingDeletions,
}

#[cfg(test)]
thread_local! {
    static REDB_ROW_READ_ERROR: RefCell<Option<(RedbRowReadScan, usize)>> = const { RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn inject_redb_row_read_error_after(scan: RedbRowReadScan, matching_rows: usize) {
    REDB_ROW_READ_ERROR.with(|fault| *fault.borrow_mut() = Some((scan, matching_rows)));
}

#[cfg(test)]
pub(crate) fn inject_redb_row_read_error<T>(
    scan: RedbRowReadScan,
    mut rows: impl Iterator<Item = MetaResult<T>>,
    mut matches: impl FnMut(&T) -> bool,
) -> impl Iterator<Item = MetaResult<T>> {
    let after = REDB_ROW_READ_ERROR.with(|fault| {
        let mut fault = fault.borrow_mut();
        if fault.is_some_and(|(target, _)| target == scan) {
            fault.take().map(|(_, after)| after)
        } else {
            None
        }
    });
    let mut matched = 0;
    let mut injected = false;
    std::iter::from_fn(move || {
        if !injected && after.is_some_and(|after| matched >= after) {
            injected = true;
            return Some(Err(MetaError::Storage(
                "injected redb row read error".to_owned(),
            )));
        }
        let row = rows.next()?;
        if row.as_ref().is_ok_and(&mut matches) {
            matched += 1;
        }
        Some(row)
    })
}

static VOLATILE_DURABILITY_WARN: Once = Once::new();
const REDB_VOLATILE_DURABILITY_BARRIER_INTERVAL_MS: u64 = 1_000;
// ponytail: page scans still block new writes; cache for five seconds and move sampling off-read-path if measured scans remain costly.
const LOCAL_STORAGE_PAGE_STATS_REFRESH_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, Default)]
struct LocalStorageCompactionStats {
    attempts: u64,
    compacted: u64,
    no_work: u64,
    skipped_busy: u64,
    errors: u64,
    last_result: Option<LocalStorageCompactionResult>,
    last_error: bool,
    last_skip_reason: Option<LocalStorageCompactionSkipReason>,
    last_duration_ns: Option<u64>,
    last_success_bytes_before: Option<u64>,
    last_success_bytes_after: Option<u64>,
}

#[derive(Debug, Clone, Copy)]
struct LocalStoragePageStats {
    allocated_pages: u64,
    leaf_pages: u64,
    branch_pages: u64,
    tree_height: u32,
    stored_bytes: u64,
    metadata_bytes: u64,
    fragmented_bytes: u64,
    page_size_bytes: u64,
}

#[derive(Debug, Clone, Copy)]
struct CachedLocalStoragePageStats {
    sampled_at: Instant,
    stats: LocalStoragePageStats,
}

#[derive(Debug, Clone, Copy, Default)]
struct LocalEventLogPruneStats {
    rows_pruned: u64,
    payload_bytes_pruned: u64,
    skipped_busy: u64,
    last_rows: Option<u64>,
    last_first_seq: Option<u64>,
    last_last_seq: Option<u64>,
    last_payload_bytes: Option<u64>,
    last_duration_ns: Option<u64>,
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct LocalEventLogPruneBatch {
    pub(crate) rows: usize,
    pub(crate) first_seq: Option<u64>,
    pub(crate) last_seq: Option<u64>,
    pub(crate) payload_bytes: u64,
    pub(crate) floor_updated: bool,
    pub(crate) skipped_busy: bool,
}

/// Exclusive redb ownership for confirmed cleanup, without mount initialization.
pub struct LocalCleanupOwner(Database);

impl LocalCleanupOwner {
    /// Local recovery may need to lock an empty or missing database after interrupted init.
    pub fn open(path: &Path, local_recovery: bool) -> MetaResult<Self> {
        let db = if local_recovery {
            RedbMetaEngine::create_database(path)
        } else {
            Database::open(path)
        };
        db.map(Self).map_err(format::redb_open_error)
    }

    /// Read the current header while retaining exclusive ownership.
    pub fn get_format_info(&self) -> MetaResult<crate::FormatInfo> {
        let txn = self
            .0
            .begin_read()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        RedbMetaEngine::read_format_info_from_read_txn(&txn)
    }
}

/// Metadata engine backed by redb.
pub struct RedbMetaEngine {
    db: Option<Arc<RwLock<Database>>>,
    read_only_db: Option<Arc<ReadOnlyDatabase>>,
    metadata_path: PathBuf,
    pub(crate) tier_capture: crate::tier::tail::Capture,
    local_storage_compaction: Mutex<LocalStorageCompactionStats>,
    local_event_log_prune: Mutex<LocalEventLogPruneStats>,
    local_storage_page_stats: Mutex<Option<CachedLocalStoragePageStats>>,
    local_storage_page_stats_refresh: Mutex<()>,
    write_metrics: Arc<MetadataWriteMetrics>,
    relaxed_durability: Option<Arc<RelaxedDurabilityRuntime>>,
    write_txn_lock: Arc<Mutex<()>>,
    scratch_mutation_lock: Mutex<()>,
    /// Bumped after replay merges a local scratch directory into a tracked one.
    scratch_replay_merge_generation: std::sync::atomic::AtomicU64,
    scratch_index: RwLock<scratch::ScratchIndex>,
    scratch_cache_dir: RwLock<Option<PathBuf>>,
    settings_cache: Mutex<volume_settings::SettingsCache>,
    invalidation_journal: Mutex<InvalidationJournal>,
    pub(crate) invalidation_notify: Arc<tokio::sync::Notify>,
    pub(crate) publication_progress: Arc<crate::publication_progress::PublicationProgress>,
    #[cfg(test)]
    allocator_state_write_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

/// A pinned redb read view for a consistent serving-checkpoint export.
///
/// Reads and exports use one MVCC snapshot while foreground writes continue.
/// Drop it after the checkpoint data is built so redb can reclaim older pages.
pub(crate) struct ServingCheckpointReadSnapshot {
    transaction: ReadTransaction,
}

impl ServingCheckpointReadSnapshot {
    /// Read a counter from this snapshot's transaction.
    pub(crate) fn get_counter(&self, name: &str) -> MetaResult<u64> {
        RedbMetaEngine::read_counter_from_read_txn(&self.transaction, name)
    }

    /// Read format metadata from this snapshot's transaction.
    pub(crate) fn format_info(&self) -> MetaResult<crate::schema::FormatInfo> {
        RedbMetaEngine::read_format_info_from_read_txn(&self.transaction)
    }

    /// Serialize the serving checkpoint visible in this snapshot.
    pub(crate) fn export_serving_checkpoint_bytes(&self) -> MetaResult<Vec<u8>> {
        let checkpoint = self.export_serving_checkpoint()?;
        postcard::to_stdvec(&checkpoint).map_err(|error| {
            MetaError::Serialization(format!("serving checkpoint encode failed: {error}"))
        })
    }

    /// Serialize this checkpoint while periodically checking for cancellation.
    pub(crate) fn export_serving_checkpoint_bytes_with_check(
        &self,
        check: &impl Fn() -> MetaResult<()>,
    ) -> MetaResult<Vec<u8>> {
        let checkpoint = self.export_serving_checkpoint_with_check(check)?;
        serialize_with_check(&checkpoint, check, "serving checkpoint")
    }

    /// Export the serving checkpoint visible in this snapshot.
    pub(crate) fn export_serving_checkpoint(
        &self,
    ) -> MetaResult<crate::snapshot::ServingCheckpoint> {
        RedbMetaEngine::export_serving_checkpoint_from_read_txn(&self.transaction)
    }

    pub(crate) fn export_serving_checkpoint_with_check(
        &self,
        check: &impl Fn() -> MetaResult<()>,
    ) -> MetaResult<crate::snapshot::ServingCheckpoint> {
        RedbMetaEngine::export_serving_checkpoint_from_read_txn_with_check(&self.transaction, check)
    }
}

struct CheckedCheckpointWriter<'a, F> {
    bytes: &'a mut Vec<u8>,
    check: &'a F,
    error: Option<MetaError>,
    next_check_at: usize,
}

pub(super) fn serialize_with_check<T: serde::Serialize>(
    value: &T,
    check: &impl Fn() -> MetaResult<()>,
    context: &str,
) -> MetaResult<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut writer = CheckedCheckpointWriter {
        bytes: &mut bytes,
        check,
        error: None,
        next_check_at: 0,
    };
    let serialization_error = postcard::to_io(value, &mut writer)
        .err()
        .map(|error| format!("{context} encode failed: {error}"));
    if let Some(error) = writer.error.take() {
        return Err(error);
    }
    if let Some(error) = serialization_error {
        return Err(MetaError::Serialization(error));
    }
    check()?;
    Ok(bytes)
}

impl<F> std::io::Write for CheckedCheckpointWriter<'_, F>
where
    F: Fn() -> MetaResult<()>,
{
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        const CHECK_INTERVAL: usize = 64 * 1024;

        for chunk in buffer.chunks(CHECK_INTERVAL) {
            // Check before the next chunk would exceed the byte budget.
            if self.bytes.len() >= self.next_check_at
                || chunk.len() > self.next_check_at - self.bytes.len()
            {
                if let Err(error) = (self.check)() {
                    self.error = Some(error);
                    return Err(std::io::Error::other("serving checkpoint export cancelled"));
                }
                self.next_check_at = self.bytes.len().saturating_add(CHECK_INTERVAL);
            }
            self.bytes.extend_from_slice(chunk);
        }
        Ok(buffer.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        if let Err(error) = (self.check)() {
            self.error = Some(error);
            return Err(std::io::Error::other("serving checkpoint export cancelled"));
        }
        Ok(())
    }
}

struct RelaxedDurabilityState {
    started: Instant,
    interval_ms: u64,
    next_barrier_ms: AtomicU64,
    pending: AtomicBool,
    force_immediate: AtomicBool,
    stopping: AtomicBool,
    wake: (Mutex<()>, Condvar),
    immediate_barriers: AtomicU64,
    #[cfg(test)]
    fail_next_barrier: AtomicBool,
    #[cfg(test)]
    after_barrier_commit: Mutex<
        Option<(
            std::sync::mpsc::SyncSender<()>,
            std::sync::mpsc::Receiver<()>,
        )>,
    >,
    /// Signalled once by the next barrier just before it takes `write_txn_lock`.
    #[cfg(test)]
    before_barrier_lock: Mutex<Option<std::sync::mpsc::SyncSender<()>>>,
    #[cfg(test)]
    wait_count: AtomicU64,
    #[cfg(test)]
    last_wait_timeout_ms: AtomicU64,
}

struct RelaxedDurabilityRuntime {
    state: Arc<RelaxedDurabilityState>,
    worker: Option<JoinHandle<()>>,
}

impl Drop for RelaxedDurabilityRuntime {
    fn drop(&mut self) {
        {
            let _wake_guard = self
                .state
                .wake
                .0
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            self.state.stopping.store(true, Ordering::Release);
            self.state.wake.1.notify_all();
        }
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

impl Drop for RedbMetaEngine {
    fn drop(&mut self) {
        // Redb writes its allocator-state checkpoint from Database::Drop.
        // Stop and join the relaxed-durability worker first so it cannot still
        // hold a database Arc or start a final barrier while that checkpoint
        // is being written.
        drop(self.relaxed_durability.take());
        drop(self.read_only_db.take());
        drop(self.db.take());
    }
}

/// Lock-free counters for one metadata write-transaction stage.
#[derive(Default)]
struct MetadataWriteStageMetrics {
    calls: AtomicU64,
    total_ns: AtomicU64,
    max_ns: AtomicU64,
}

/// Lock-free timing counters for redb write transaction stages.
#[derive(Default)]
struct MetadataWriteMetrics {
    begin_write: MetadataWriteStageMetrics,
    mutation: MetadataWriteStageMetrics,
    commit: MetadataWriteStageMetrics,
    batch: MetadataBatchWriteMetrics,
}

struct MetadataBatchWriteMetrics {
    batches: AtomicU64,
    requested_ops: AtomicU64,
    actual_ops: AtomicU64,
    estimated_slices: AtomicU64,
    estimated_payload_bytes: AtomicU64,
    failures: AtomicU64,
    rollback_index: AtomicU64,
    total_ns: AtomicU64,
}

const NO_ROLLBACK_INDEX: u64 = u64::MAX;

#[derive(Clone, Copy)]
struct EstimatedBatchMetrics {
    slices: u64,
    payload_bytes: u64,
}

impl Default for MetadataBatchWriteMetrics {
    fn default() -> Self {
        Self {
            batches: AtomicU64::new(0),
            requested_ops: AtomicU64::new(0),
            actual_ops: AtomicU64::new(0),
            estimated_slices: AtomicU64::new(0),
            estimated_payload_bytes: AtomicU64::new(0),
            failures: AtomicU64::new(0),
            rollback_index: AtomicU64::new(NO_ROLLBACK_INDEX),
            total_ns: AtomicU64::new(0),
        }
    }
}

impl MetadataWriteMetrics {
    fn observe_batch(
        &self,
        requested_ops: u64,
        actual_ops: u64,
        estimated: EstimatedBatchMetrics,
        failure_index: Option<usize>,
        failed: bool,
        elapsed: Duration,
    ) {
        self.batch.batches.fetch_add(1, Ordering::Relaxed);
        self.batch
            .requested_ops
            .fetch_add(requested_ops, Ordering::Relaxed);
        self.batch
            .actual_ops
            .fetch_add(actual_ops, Ordering::Relaxed);
        self.batch
            .estimated_slices
            .fetch_add(estimated.slices, Ordering::Relaxed);
        self.batch
            .estimated_payload_bytes
            .fetch_add(estimated.payload_bytes, Ordering::Relaxed);
        self.batch.total_ns.fetch_add(
            elapsed.as_nanos().min(u128::from(u64::MAX)) as u64,
            Ordering::Relaxed,
        );
        if failed {
            self.batch.failures.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(index) = failure_index {
            self.batch
                .rollback_index
                .store(index as u64, Ordering::Relaxed);
        }
    }

    fn observe(stage: &MetadataWriteStageMetrics, elapsed: Duration) {
        let elapsed_ns = elapsed.as_nanos().min(u128::from(u64::MAX)) as u64;
        // Snapshot readers may observe the three relaxed counters between updates;
        // this deliberate tearing keeps the hot write path lock-free.
        stage.calls.fetch_add(1, Ordering::Relaxed);
        stage.total_ns.fetch_add(elapsed_ns, Ordering::Relaxed);
        stage.max_ns.fetch_max(elapsed_ns, Ordering::Relaxed);
    }

    fn snapshot_stage(stage: &MetadataWriteStageMetrics) -> MetadataWriteStageTiming {
        MetadataWriteStageTiming {
            calls: stage.calls.load(Ordering::Relaxed),
            total_ns: stage.total_ns.load(Ordering::Relaxed),
            max_ns: stage.max_ns.load(Ordering::Relaxed),
        }
    }

    fn snapshot(&self) -> MetadataWriteObservability {
        MetadataWriteObservability {
            begin_write: Self::snapshot_stage(&self.begin_write),
            mutation: Self::snapshot_stage(&self.mutation),
            commit: Self::snapshot_stage(&self.commit),
            batch: MetadataBatchWriteObservability {
                batches: self.batch.batches.load(Ordering::Relaxed),
                requested_ops: self.batch.requested_ops.load(Ordering::Relaxed),
                actual_ops: self.batch.actual_ops.load(Ordering::Relaxed),
                estimated_slices: self.batch.estimated_slices.load(Ordering::Relaxed),
                estimated_payload_bytes: self.batch.estimated_payload_bytes.load(Ordering::Relaxed),
                failures: self.batch.failures.load(Ordering::Relaxed),
                rollback_index: match self.batch.rollback_index.load(Ordering::Relaxed) {
                    NO_ROLLBACK_INDEX => None,
                    index => Some(index),
                },
                total_ns: self.batch.total_ns.load(Ordering::Relaxed),
            },
        }
    }
}

#[cfg(test)]
pub(crate) struct CounterWriteTransaction<'a> {
    txn: &'a WriteTransaction,
}

mod mutation_range;
use mutation_range::MutationRange;

pub(crate) struct RedbWriteTransaction<'a> {
    event_start: Option<u64>,
    txn: WriteTransaction,
    _db: RwLockReadGuard<'a, Database>,
    _write_txn_guard: MutexGuard<'a, ()>,
    write_metrics: &'a MetadataWriteMetrics,
    mutation_started: Instant,
    relaxed_durability: Option<&'a RelaxedDurabilityRuntime>,
    settings_cache: &'a Mutex<volume_settings::SettingsCache>,
    settings_changed: Cell<bool>,
    invalidation_journal: &'a Mutex<InvalidationJournal>,
    invalidation_notify: &'a tokio::sync::Notify,
    invalidations: RefCell<PendingInvalidations>,
    serving_correction_exempt: RefCell<Option<ServingCorrectionExempt>>,
    invalidations_suppressed: Cell<bool>,
}

fn begin_redb_write_txn(
    db: &Database,
    relaxed_durability: Option<&RelaxedDurabilityRuntime>,
) -> MetaResult<WriteTransaction> {
    let mut txn = db
        .begin_write()
        .map_err(|e| MetaError::Storage(e.to_string()))?;
    if let Some(runtime) = relaxed_durability {
        txn.set_durability(if runtime.state.force_immediate.load(Ordering::Acquire) {
            Durability::Immediate
        } else {
            Durability::None
        })
        .map_err(|e| MetaError::Storage(e.to_string()))?;
    }
    Ok(txn)
}

fn begin_immediate_redb_write_txn(db: &Database) -> MetaResult<WriteTransaction> {
    let mut txn = db
        .begin_write()
        .map_err(|e| MetaError::Storage(e.to_string()))?;
    txn.set_durability(Durability::Immediate)
        .map_err(|e| MetaError::Storage(e.to_string()))?;
    Ok(txn)
}

fn immediate_metadata_barrier(
    db: &RwLock<Database>,
    write_txn_lock: &Mutex<()>,
    relaxed_durability: Option<&RelaxedDurabilityState>,
) -> MetaResult<()> {
    let pending_was_cleared = relaxed_durability
        .map(|state| state.pending.swap(false, Ordering::AcqRel))
        .unwrap_or(false);
    let result: MetaResult<()> = (|| {
        #[cfg(test)]
        if relaxed_durability
            .is_some_and(|state| state.fail_next_barrier.swap(false, Ordering::AcqRel))
        {
            return Err(MetaError::Storage(
                "simulated metadata barrier failure".to_string(),
            ));
        }

        #[cfg(test)]
        if let Some(reached) = relaxed_durability.and_then(|state| {
            state
                .before_barrier_lock
                .lock()
                .ok()
                .and_then(|mut hook| hook.take())
        }) {
            let _ = reached.send(());
        }

        let _write_txn_guard = write_txn_lock
            .lock()
            .map_err(|_| MetaError::Storage("redb write lock poisoned".to_string()))?;
        let db = db
            .read()
            .map_err(|_| MetaError::Storage("redb lock poisoned".to_string()))?;
        let mut txn = db
            .begin_write()
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        txn.set_durability(Durability::Immediate)
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        txn.commit()
            .map_err(|error| MetaError::Storage(error.to_string()))?;

        #[cfg(test)]
        if let Some(barrier) = relaxed_durability.and_then(|state| {
            state
                .after_barrier_commit
                .lock()
                .ok()
                .and_then(|mut hook| hook.take())
        }) {
            let _ = barrier.0.send(());
            let _ = barrier.1.recv_timeout(Duration::from_secs(10));
        }

        Ok(())
    })();
    if result.is_err()
        && pending_was_cleared
        && let Some(state) = relaxed_durability
    {
        state.pending.store(true, Ordering::Release);
    }
    result?;
    if let Some(state) = relaxed_durability {
        state.immediate_barriers.fetch_add(1, Ordering::Relaxed);
        let elapsed_ms = state
            .started
            .elapsed()
            .as_millis()
            .min(u128::from(u64::MAX)) as u64;
        state.next_barrier_ms.store(
            elapsed_ms.saturating_add(state.interval_ms),
            Ordering::Release,
        );
    }
    Ok(())
}

fn relaxed_barrier_due(state: &RelaxedDurabilityState) -> bool {
    let elapsed_ms = state
        .started
        .elapsed()
        .as_millis()
        .min(u128::from(u64::MAX)) as u64;
    elapsed_ms >= state.next_barrier_ms.load(Ordering::Acquire)
}

fn relaxed_barrier_wait_timeout(state: &RelaxedDurabilityState) -> Duration {
    let elapsed_ms = state
        .started
        .elapsed()
        .as_millis()
        .min(u128::from(u64::MAX)) as u64;
    let next_barrier_ms = state.next_barrier_ms.load(Ordering::Acquire);
    Duration::from_millis(
        next_barrier_ms
            .checked_sub(elapsed_ms)
            .unwrap_or(state.interval_ms),
    )
}

fn start_relaxed_durability_runtime_with_interval(
    db: &Arc<RwLock<Database>>,
    write_txn_lock: Arc<Mutex<()>>,
    interval: Duration,
) -> MetaResult<Arc<RelaxedDurabilityRuntime>> {
    let interval_ms = interval.as_millis().min(u128::from(u64::MAX)) as u64;
    let state = Arc::new(RelaxedDurabilityState {
        started: Instant::now(),
        interval_ms,
        next_barrier_ms: AtomicU64::new(interval_ms),
        pending: AtomicBool::new(false),
        force_immediate: AtomicBool::new(false),
        stopping: AtomicBool::new(false),
        wake: (Mutex::new(()), Condvar::new()),
        immediate_barriers: AtomicU64::new(0),
        #[cfg(test)]
        fail_next_barrier: AtomicBool::new(false),
        #[cfg(test)]
        after_barrier_commit: Mutex::new(None),
        #[cfg(test)]
        before_barrier_lock: Mutex::new(None),
        #[cfg(test)]
        wait_count: AtomicU64::new(0),
        #[cfg(test)]
        last_wait_timeout_ms: AtomicU64::new(0),
    });
    let worker_state = Arc::clone(&state);
    let worker_write_txn_lock = Arc::clone(&write_txn_lock);
    let weak_db: Weak<RwLock<Database>> = Arc::downgrade(db);
    let worker = std::thread::Builder::new()
        .name("studiofs-redb-durability".to_string())
        .spawn(move || {
            loop {
                let guard = worker_state
                    .wake
                    .0
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if worker_state.stopping.load(Ordering::Acquire) {
                    break;
                }
                let wait_timeout = relaxed_barrier_wait_timeout(&worker_state);
                #[cfg(test)]
                {
                    worker_state.last_wait_timeout_ms.store(
                        wait_timeout.as_millis().min(u128::from(u64::MAX)) as u64,
                        Ordering::Release,
                    );
                    worker_state.wait_count.fetch_add(1, Ordering::Release);
                }
                let (guard, _) = worker_state
                    .wake
                    .1
                    .wait_timeout(guard, wait_timeout)
                    .unwrap_or_else(|e| e.into_inner());
                drop(guard);
                if worker_state.stopping.load(Ordering::Acquire) {
                    break;
                }
                if !worker_state.pending.load(Ordering::Acquire)
                    || !relaxed_barrier_due(&worker_state)
                {
                    continue;
                }
                let Some(db) = weak_db.upgrade() else {
                    break;
                };
                if let Err(error) =
                    immediate_metadata_barrier(&db, &worker_write_txn_lock, Some(&worker_state))
                {
                    warn!(%error, "periodic redb metadata durability barrier failed");
                }
            }
        })
        .map_err(|error| {
            MetaError::Storage(format!("failed to spawn redb durability worker: {error}"))
        })?;
    Ok(Arc::new(RelaxedDurabilityRuntime {
        state,
        worker: Some(worker),
    }))
}

fn begin_redb_read_txn(db: &dyn ReadableDatabase) -> MetaResult<ReadTransaction> {
    db.begin_read()
        .map_err(|e| MetaError::Storage(e.to_string()))
}

#[cfg(test)]
impl CounterWriteTransaction<'_> {
    pub(crate) fn set(&self, name: &str, value: u64) -> MetaResult<()> {
        let mut table = self
            .txn
            .open_table(COUNTERS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        table
            .insert(name, value)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    }
}

impl Deref for RedbWriteTransaction<'_> {
    type Target = WriteTransaction;

    fn deref(&self) -> &Self::Target {
        &self.txn
    }
}

/// Inodes whose cleanup intents are not serving corrections; see
/// [`RedbWriteTransaction::exempt_from_serving_corrections`].
struct ServingCorrectionExempt {
    inodes: HashSet<Ino>,
    parents: HashSet<Ino>,
}

/// Guard returned by [`RedbWriteTransaction::invalidation_scope`].
pub(crate) struct InvalidationScope<'t, 'db> {
    txn: &'t RedbWriteTransaction<'db>,
    outer: Option<PendingInvalidations>,
}

impl InvalidationScope<'_, '_> {
    /// Drops every scope journaled since the guard was created.
    pub(crate) fn discard(mut self) {
        if let Some(outer) = self.outer.take() {
            *self.txn.invalidations.borrow_mut() = outer;
        }
    }
}

impl Drop for InvalidationScope<'_, '_> {
    fn drop(&mut self) {
        if let Some(mut outer) = self.outer.take() {
            let mut current = self.txn.invalidations.borrow_mut();
            outer.absorb(std::mem::take(&mut *current));
            *current = outer;
        }
    }
}

impl RedbWriteTransaction<'_> {
    /// Read a metadata counter from the write transaction's consistent view.
    pub(crate) fn get_counter(&self, name: &str) -> MetaResult<u64> {
        let counters = self
            .txn
            .open_table(COUNTERS_TABLE)
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        Ok(counters
            .get(name)
            .map_err(|error| MetaError::Storage(error.to_string()))?
            .map_or(0, |value| value.value()))
    }

    pub(crate) fn invalidate(&self, intent: InvalidationIntent) {
        if matches!(intent, InvalidationIntent::Reset) {
            self.settings_changed.set(true);
        }
        if self.invalidations_suppressed.get() {
            return;
        }
        let correction = self.is_serving_correction(&intent);
        let mut invalidations = self.invalidations.borrow_mut();
        if correction {
            invalidations.note_serving_correction();
        }
        invalidations.push(intent);
    }

    /// Journals the following scopes separately until the returned guard is
    /// resolved. [`InvalidationScope::discard`] drops them, for a write that
    /// left the serving view exactly as it was; dropping the guard otherwise
    /// keeps them. Isolation means an overflow to `Reset` inside the scope
    /// cannot destroy the intents journaled before it.
    pub(crate) fn invalidation_scope(&self) -> InvalidationScope<'_, '_> {
        let outer = std::mem::take(&mut *self.invalidations.borrow_mut());
        InvalidationScope {
            txn: self,
            outer: Some(outer),
        }
    }

    /// Whether an intent journaled so far announces a serving correction;
    /// see [`Self::exempt_from_serving_corrections`].
    pub(crate) fn has_serving_corrections(&self) -> bool {
        self.invalidations.borrow().has_serving_correction()
    }

    /// Classifies later intents that only concern `inodes` (their
    /// attributes, content or names, and the directory and attributes of a
    /// parent of such a name) as cleanup rather than serving corrections.
    /// Without an exemption every journaled intent is a correction.
    pub(crate) fn exempt_from_serving_corrections(&self, inodes: HashSet<Ino>) {
        *self.serving_correction_exempt.borrow_mut() = Some(ServingCorrectionExempt {
            inodes,
            parents: HashSet::new(),
        });
    }

    fn is_serving_correction(&self, intent: &InvalidationIntent) -> bool {
        let mut exempt = self.serving_correction_exempt.borrow_mut();
        let Some(exempt) = exempt.as_mut() else {
            return true;
        };
        match intent {
            InvalidationIntent::Entry {
                parent,
                ino: Some(ino),
                ..
            } if exempt.inodes.contains(ino) => {
                // Entry intents precede their parent's directory and
                // attribute intents.
                exempt.parents.insert(*parent);
                false
            }
            InvalidationIntent::Attributes { ino } => {
                !exempt.inodes.contains(ino) && !exempt.parents.contains(ino)
            }
            InvalidationIntent::Content { ino } => !exempt.inodes.contains(ino),
            InvalidationIntent::Directory { ino } => !exempt.parents.contains(ino),
            InvalidationIntent::Entry { .. } | InvalidationIntent::Reset => true,
        }
    }

    /// Whether scopes recorded now would be dropped by [`Self::without_invalidations`].
    pub(crate) fn invalidations_suppressed(&self) -> bool {
        self.invalidations_suppressed.get()
    }

    /// Runs `apply` without journaling the invalidation scopes it records.
    ///
    /// Only for writes that cannot change what the local serving view already
    /// exposed, such as mirroring this client's own acknowledged events into
    /// the remote-visible base tables.
    pub(crate) fn without_invalidations<T>(&self, apply: impl FnOnce() -> T) -> T {
        let previous = self.invalidations_suppressed.replace(true);
        let result = apply();
        self.invalidations_suppressed.set(previous);
        result
    }

    pub(crate) fn commit(self) -> MetaResult<()> {
        self.commit_with_range().map(|_| ())
    }

    fn commit_with_range(self) -> MetaResult<Option<(u64, u64)>> {
        self.update_logical_usage()?;
        let range = match self.event_start {
            Some(start) => Some((
                start,
                self.get_counter(crate::schema::counters::NEXT_EVENT_SEQ)?,
            )),
            None => None,
        };
        let Self {
            txn,
            _db,
            write_metrics,
            mutation_started,
            relaxed_durability,
            _write_txn_guard,
            settings_cache,
            settings_changed,
            invalidation_journal,
            invalidation_notify,
            invalidations,
            event_start: _,
            invalidations_suppressed: _,
            serving_correction_exempt: _,
        } = self;
        // Retire old hits before redb can publish, without holding the cache lock over fsync.
        let settings_commit = settings_changed
            .get()
            .then(|| volume_settings::SettingsCommit::begin(settings_cache));
        let commit_started = Instant::now();
        MetadataWriteMetrics::observe(&write_metrics.mutation, commit_started - mutation_started);
        #[cfg(test)]
        if settings_changed.get()
            && let Some(hook) = volume_settings::BEFORE_SETTINGS_COMMIT.take()
        {
            hook()?;
        }
        let result = txn
            .commit()
            .map_err(|error| MetaError::Storage(error.to_string()));
        drop(settings_commit);
        if result.is_ok()
            && let Some(runtime) = relaxed_durability
            && !runtime.state.force_immediate.load(Ordering::Acquire)
        {
            runtime.state.pending.store(true, Ordering::Release);
        }
        MetadataWriteMetrics::observe(&write_metrics.commit, commit_started.elapsed());
        // Retain the writer guard through publication so generations have the
        // same order as successful commits, including concurrent replay callers.
        if result.is_ok()
            && invalidation_journal
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .publish(invalidations.into_inner())
        {
            invalidation_notify.notify_one();
        }
        result?;
        if let Some(bounds) = range {
            MutationRange::record(invalidation_notify, bounds);
        }
        drop(_write_txn_guard);
        Ok(range)
    }

    pub(crate) fn abort(self) -> Result<(), redb::StorageError> {
        let Self {
            txn,
            _db,
            write_metrics,
            mutation_started,
            ..
        } = self;
        // Abort latency itself is intentionally excluded; mutation ends when abort starts,
        // matching commit accounting before the durable commit call.
        MetadataWriteMetrics::observe(&write_metrics.mutation, mutation_started.elapsed());
        txn.abort()
    }
}

#[cfg(test)]
thread_local! {
    static READ_TXNS: Cell<usize> = const { Cell::new(0) };
}

impl RedbMetaEngine {
    pub(crate) fn update_counters_in_txn(
        txn: &WriteTransaction,
        positions: &[(&str, Option<u64>)],
    ) -> MetaResult<()> {
        let mut table = txn
            .open_table(COUNTERS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        for &(name, value) in positions {
            let Some(value) = value else {
                continue;
            };
            let stored = table
                .get(name)
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            let stored_value = stored.map(|stored| stored.value());
            let should_insert = stored_value.is_none_or(|stored| value > stored);
            if should_insert {
                table
                    .insert(name, value)
                    .map_err(|e| MetaError::Storage(e.to_string()))?;
            }
        }
        Ok(())
    }

    pub(crate) fn seal_relaxed_durability_for_close(&self) {
        if let Some(runtime) = &self.relaxed_durability {
            runtime.state.force_immediate.store(true, Ordering::Release);
        }
    }

    pub(crate) fn apply_redb_repair_recovery(
        &self,
        events: &[crate::events::MetaEvent],
        obsolete_recovery_inodes: &[crate::types::Ino],
    ) -> MetaResult<()> {
        if events.is_empty() && obsolete_recovery_inodes.is_empty() {
            return Ok(());
        }

        let txn = self.begin_immediate_write_txn()?;
        if !events.is_empty() {
            Self::apply_replica_serving_state_in_txn(&txn, events, false)?;
            Self::rebuild_inode_lifecycle_table_in_txn(&txn)?;
        }
        for ino in obsolete_recovery_inodes {
            Self::remove_pending_regular_file_recovery_in_txn(&txn, *ino)?;
        }
        txn.commit()
            .map_err(|error| MetaError::Storage(error.to_string()))
    }

    pub(crate) fn begin_read_txn(&self) -> MetaResult<ReadTransaction> {
        #[cfg(test)]
        READ_TXNS.set(READ_TXNS.get() + 1);
        if let Some(db) = self.db.as_ref() {
            let db = db
                .read()
                .map_err(|_| MetaError::Storage("redb lock poisoned".to_string()))?;
            return begin_redb_read_txn(&*db);
        }

        self.read_only_db
            .as_ref()
            .ok_or_else(|| MetaError::Storage("redb database handle is unavailable".to_string()))?
            .begin_read()
            .map_err(|error| MetaError::Storage(error.to_string()))
    }

    pub(crate) fn begin_serving_checkpoint_snapshot(
        &self,
    ) -> MetaResult<ServingCheckpointReadSnapshot> {
        Ok(ServingCheckpointReadSnapshot {
            transaction: self.begin_read_txn()?,
        })
    }

    /// Read the exclusive local event-log end and durable PG acknowledgment
    /// cursor from one redb MVCC snapshot.
    pub(crate) fn local_outbound_ack_positions(&self) -> MetaResult<(u64, u64)> {
        let txn = self.begin_read_txn()?;
        Self::local_outbound_ack_positions_from_read_txn(&txn)
    }

    pub(crate) fn local_outbound_ack_positions_from_read_txn(
        txn: &ReadTransaction,
    ) -> MetaResult<(u64, u64)> {
        let local_event_end =
            Self::read_counter_from_read_txn(txn, crate::schema::counters::NEXT_EVENT_SEQ)?.max(1);
        let durable_cursor = Self::read_counter_from_read_txn(
            txn,
            crate::schema::counters::LOCAL_PG_FLUSHED_EVENT_SEQ,
        )?;
        let pruned_through = Self::read_counter_from_read_txn(
            txn,
            crate::schema::counters::LOCAL_EVENT_LOG_PRUNED_THROUGH_SEQ,
        )?;
        let durable_cursor = if pruned_through == 0 {
            durable_cursor
        } else {
            durable_cursor.max(pruned_through.saturating_add(1))
        }
        .max(1);
        Ok((local_event_end, durable_cursor))
    }

    pub(crate) fn begin_write_txn(&self) -> MetaResult<RedbWriteTransaction<'_>> {
        #[cfg(test)]
        test_support::WRITE_TXN_ATTEMPT.with(|sender| {
            if let Some(sender) = sender.borrow_mut().take() {
                let _ = sender.send(());
            }
        });
        let write_txn_guard = self
            .write_txn_lock
            .lock()
            .map_err(|_| MetaError::Storage("redb write lock poisoned".to_string()))?;
        self.begin_write_txn_with_guard(write_txn_guard)
    }

    fn try_begin_write_txn(&self) -> MetaResult<Option<RedbWriteTransaction<'_>>> {
        let write_txn_guard = match self.write_txn_lock.try_lock() {
            Ok(guard) => guard,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
            Err(std::sync::TryLockError::Poisoned(_)) => {
                return Err(MetaError::Storage("redb write lock poisoned".to_string()));
            }
        };
        self.begin_write_txn_with_guard(write_txn_guard).map(Some)
    }

    fn begin_write_txn_with_guard<'a>(
        &'a self,
        write_txn_guard: MutexGuard<'a, ()>,
    ) -> MetaResult<RedbWriteTransaction<'a>> {
        let db = self.db.as_ref().ok_or_else(|| MetaError::AccessDenied {
            ino: ROOT_INO,
            principal: "snapshot-read-only".to_string(),
            required: AccessLevel::ReadWrite,
            actual: AccessLevel::ReadOnly,
        })?;
        let db = db
            .read()
            .map_err(|_| MetaError::Storage("redb lock poisoned".to_string()))?;
        let started = Instant::now();
        let result = begin_redb_write_txn(&db, self.relaxed_durability.as_deref());
        MetadataWriteMetrics::observe(&self.write_metrics.begin_write, started.elapsed());
        let txn = result?;
        let mut write = RedbWriteTransaction {
            event_start: None,
            txn,
            _db: db,
            _write_txn_guard: write_txn_guard,
            write_metrics: &self.write_metrics,
            mutation_started: Instant::now(),
            relaxed_durability: self.relaxed_durability.as_deref(),
            settings_cache: &self.settings_cache,
            settings_changed: Cell::new(false),
            invalidation_journal: &self.invalidation_journal,
            invalidation_notify: &self.invalidation_notify,
            invalidations: RefCell::default(),
            serving_correction_exempt: RefCell::default(),
            invalidations_suppressed: Cell::new(false),
        };
        if MutationRange::active(write.invalidation_notify) {
            write.event_start = Some(write.get_counter(crate::schema::counters::NEXT_EVENT_SEQ)?);
        }
        Ok(write)
    }

    pub(crate) fn begin_immediate_write_txn(&self) -> MetaResult<RedbWriteTransaction<'_>> {
        let write_txn_guard = self
            .write_txn_lock
            .lock()
            .map_err(|_| MetaError::Storage("redb write lock poisoned".to_string()))?;
        let db = self.db.as_ref().ok_or_else(|| MetaError::AccessDenied {
            ino: ROOT_INO,
            principal: "snapshot-read-only".to_string(),
            required: AccessLevel::ReadWrite,
            actual: AccessLevel::ReadOnly,
        })?;
        let db = db
            .read()
            .map_err(|_| MetaError::Storage("redb lock poisoned".to_string()))?;
        let started = Instant::now();
        let result = begin_immediate_redb_write_txn(&db);
        MetadataWriteMetrics::observe(&self.write_metrics.begin_write, started.elapsed());
        let txn = result?;
        let mut write = RedbWriteTransaction {
            event_start: None,
            txn,
            _db: db,
            _write_txn_guard: write_txn_guard,
            write_metrics: &self.write_metrics,
            mutation_started: Instant::now(),
            relaxed_durability: None,
            settings_cache: &self.settings_cache,
            settings_changed: Cell::new(false),
            invalidation_journal: &self.invalidation_journal,
            invalidation_notify: &self.invalidation_notify,
            invalidations: RefCell::default(),
            serving_correction_exempt: RefCell::default(),
            invalidations_suppressed: Cell::new(false),
        };
        if MutationRange::active(write.invalidation_notify) {
            write.event_start = Some(write.get_counter(crate::schema::counters::NEXT_EVENT_SEQ)?);
        }
        Ok(write)
    }

    fn create_database(path: &Path) -> Result<Database, redb::DatabaseError> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;

            // Supply the creation mode before redb writes any metadata. As with
            // Database::create, redb owns locking and initializes only empty files.
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .open(path)?;
            Database::builder().create_with_backend(redb::backends::FileBackend::new(file))
        }
        #[cfg(not(unix))]
        Database::create(path)
    }

    /// Open or create a metadata database at the given path.
    pub fn open(path: impl AsRef<Path>) -> MetaResult<Self> {
        Self::open_with_relaxed_interval(
            path,
            Duration::from_millis(REDB_VOLATILE_DURABILITY_BARRIER_INTERVAL_MS),
            false,
        )
    }

    /// Own an existing stopped cache for explicit format adoption.
    /// Normal mount startup uses `open` and rejects legacy formats.
    pub fn open_for_format_upgrade(path: impl AsRef<Path>) -> MetaResult<Self> {
        Self::open_with_relaxed_interval(
            path,
            Duration::from_millis(REDB_VOLATILE_DURABILITY_BARRIER_INTERVAL_MS),
            true,
        )
    }

    fn open_with_relaxed_interval(
        path: impl AsRef<Path>,
        durability_interval: Duration,
        format_upgrade: bool,
    ) -> MetaResult<Self> {
        let path = path.as_ref();
        // Validate a clean file before any writable open can change redb bookkeeping.
        // Only a missing path permits creation. An unclean existing file may be repaired
        // under the exclusive writer lock.
        let db = match Self::open_readonly(path) {
            Ok(readonly) => {
                {
                    let txn = readonly
                        .begin_read()
                        .map_err(|error| MetaError::Storage(error.to_string()))?;
                    let checked = if format_upgrade {
                        Self::read_format_info_for_upgrade_from_read_txn(&txn)
                    } else {
                        Self::read_format_info_from_read_txn(&txn)
                    };
                    match checked {
                        Ok(_) => {}
                        Err(MetaError::NotFormatted) if !format_upgrade => {}
                        Err(error) => return Err(error),
                    }
                }
                drop(readonly);
                Database::open(path)
            }
            Err(MetaError::RedbRepairRequired) => Database::open(path),
            Err(MetaError::NotFormatted) if !format_upgrade => {
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent).map_err(|error| {
                        MetaError::Storage(format!("failed to create directory for redb: {error}"))
                    })?;
                }
                Self::create_database(path)
            }
            // An interrupted create can leave a zero-byte file. redb samples the
            // length under its exclusive lock, so create() only initializes it
            // while it is still empty.
            Err(MetaError::RedbOpen(_))
                if !format_upgrade
                    && std::fs::metadata(path)
                        .is_ok_and(|metadata| metadata.is_file() && metadata.len() == 0) =>
            {
                Self::create_database(path)
            }
            Err(error) => return Err(error),
        }
        .map_err(format::redb_open_error)?;

        Self::initialize_database(db, path, durability_interval, format_upgrade)
    }

    /// The OS releases the anonymous checkpoint even when the process exits
    /// without running destructors. Never reopen or sweep a previous replica.
    #[cfg(feature = "postgres")]
    pub(crate) fn open_private_replica(root: &Path) -> MetaResult<Self> {
        let file = tempfile::tempfile_in(root)
            .map_err(|_| MetaError::Storage("cannot create private replica".into()))?;
        let db = Database::builder()
            .create_with_backend(redb::backends::FileBackend::new(file))
            .map_err(format::redb_open_error)?;
        Self::initialize_database(
            db,
            &root.join("published.redb"),
            Duration::from_millis(REDB_VOLATILE_DURABILITY_BARRIER_INTERVAL_MS),
            false,
        )
    }

    fn initialize_database(
        db: Database,
        path: &Path,
        durability_interval: Duration,
        format_upgrade: bool,
    ) -> MetaResult<Self> {
        let persisted_format = {
            let txn = db
                .begin_read()
                .map_err(|e| MetaError::Storage(e.to_string()))?;
            let format = if format_upgrade {
                Self::read_format_info_for_upgrade_from_read_txn(&txn)
            } else {
                Self::read_format_info_from_read_txn(&txn)
            };
            match format {
                Ok(format_info) => Some(format_info),
                Err(MetaError::NotFormatted) if !format_upgrade => None,
                Err(error) => return Err(error),
            }
        };

        {
            let txn = begin_redb_write_txn(&db, None)?;
            txn.open_table(SCRATCH_INODES)
                .map_err(scratch::storage_error)?;
            txn.open_table(SCRATCH_DENTRIES)
                .map_err(scratch::storage_error)?;
            txn.open_table(SCRATCH_OVERLAY)
                .map_err(scratch::storage_error)?;
            txn.open_table(SCRATCH_XATTRS)
                .map_err(scratch::storage_error)?;
            txn.open_table(SCRATCH_SYMLINKS)
                .map_err(scratch::storage_error)?;
            txn.open_table(SCRATCH_CONFLICTS)
                .map_err(scratch::storage_error)?;
            txn.open_table(SCRATCH_ORPHANS)
                .map_err(scratch::storage_error)?;
            let _ = txn.open_table(SETTINGS_TABLE);
            let _ = txn.open_table(COUNTERS_TABLE);
            let _ = txn.open_table(LOCAL_ALLOCATOR_STATE_TABLE);
            let _ = txn.open_table(INODES_TABLE);
            let _ = txn.open_table(BASE_INODES_TABLE);
            let _ = txn.open_table(INODE_LIFECYCLE_TABLE);
            let _ = txn.open_table(PENDING_REGULAR_FILE_RECOVERY_TABLE);
            let _ = txn.open_table(PENDING_BASE_REPLACEMENT_TABLE);
            let _ = txn.open_table(INODE_TOMBSTONES_TABLE);
            let _ = txn.open_table(DENTRIES_TABLE);
            let _ = txn.open_table(DENTRIES_BY_INODE_TABLE);
            let _ = txn.open_table(BASE_DENTRIES_TABLE);
            let _ = txn.open_table(BASE_DENTRIES_BY_INODE_TABLE);
            let _ = txn.open_table(DENTRIES_BY_FOLDED_NAME_TABLE);
            let _ = txn.open_table(BASE_DENTRIES_BY_FOLDED_NAME_TABLE);
            let _ = txn.open_table(DENTRY_TOMBSTONES_TABLE);
            let _ = txn.open_table(DIRECTORY_ALIASES_TABLE);
            let _ = txn.open_table(REGULAR_FILE_OVERLAY_TABLE);
            let _ = txn.open_table(REGULAR_FILE_BASE_TABLE);
            let _ = txn.open_table(PENDING_REGULAR_FILE_COMPACTION_TABLE);
            let _ = txn.open_table(PENDING_DELETIONS_TABLE);
            let _ = txn.open_table(PENDING_CREATES_TABLE);
            let _ = txn.open_table(DEFERRED_DELETES_TABLE);
            let _ = txn.open_table(UNDO_LOG_TABLE);
            let _ = txn.open_table(SYMLINKS_TABLE);
            let _ = txn.open_table(BASE_SYMLINKS_TABLE);
            let _ = txn.open_table(SYMLINK_TOMBSTONES_TABLE);
            let _ = txn.open_table(XATTRS_TABLE);
            let _ = txn.open_table(BASE_XATTRS_TABLE);
            let _ = txn.open_table(XATTR_TOMBSTONES_TABLE);
            let _ = txn.open_table(ACL_RULES_TABLE);
            let _ = txn.open_table(BASE_ACL_RULES_TABLE);
            let _ = txn.open_table(ACL_RULE_TOMBSTONES_TABLE);
            let _ = txn.open_table(EVENT_LOG_TABLE);
            let _ = txn.open_table(LOCAL_UPLOAD_LEDGER_TABLE);
            txn.commit()
                .map_err(|e| MetaError::Storage(e.to_string()))?;
        }

        debug!("opened metadata database at {:?}", path);
        let db = Arc::new(RwLock::new(db));
        let write_txn_lock = Arc::new(Mutex::new(()));
        let relaxed_durability = Some(start_relaxed_durability_runtime_with_interval(
            &db,
            Arc::clone(&write_txn_lock),
            durability_interval,
        )?);
        VOLATILE_DURABILITY_WARN.call_once(|| {
            debug!(
                interval_ms = durability_interval.as_millis() as u64,
                "volatile redb metadata durability is enabled with bounded periodic and explicit barriers"
            );
        });
        let engine = Self {
            db: Some(db),
            read_only_db: None,
            metadata_path: path.to_path_buf(),
            tier_capture: Default::default(),
            local_storage_compaction: Mutex::default(),
            local_event_log_prune: Mutex::default(),
            local_storage_page_stats: Mutex::default(),
            local_storage_page_stats_refresh: Mutex::default(),
            write_metrics: Arc::new(MetadataWriteMetrics::default()),
            relaxed_durability,
            write_txn_lock,
            scratch_mutation_lock: Mutex::new(()),
            scratch_replay_merge_generation: std::sync::atomic::AtomicU64::new(0),
            scratch_index: RwLock::new(scratch::ScratchIndex::default()),
            scratch_cache_dir: RwLock::new(None),
            settings_cache: Mutex::default(),
            invalidation_journal: Mutex::default(),
            invalidation_notify: Arc::new(tokio::sync::Notify::new()),
            publication_progress: Arc::default(),
            #[cfg(test)]
            allocator_state_write_hook: Mutex::new(None),
        };
        engine.refresh_scratch_index()?;
        if !format_upgrade {
            engine.ensure_dentry_by_inode_indexes()?;
            // A shared-remote-backed cache defers an unacknowledged retained child purge.
            let replicated = persisted_format
                .as_ref()
                .is_some_and(|format| format.metadata.backend.is_shared_remote());
            let _ = engine.recover_undo_logs_guarded(replicated)?;
        }

        match persisted_format {
            Some(format_info) => {
                if !format_upgrade {
                    engine.ensure_inode_lifecycle_table()?;
                }
                debug!(
                    "format version {} is up to date",
                    format_info.format_version
                );
            }
            None => {
                debug!("new database (not yet formatted) — skipping migration check");
            }
        }

        Ok(engine)
    }

    /// Open an existing metadata database through redb's read-only backend.
    ///
    /// Unlike [`Self::open`], this path never creates tables, repairs rows, or
    /// starts a durability worker. It holds a shared lock for the lifetime of
    /// this handle, for snapshot artifacts and inspection of stopped caches.
    pub fn open_read_only(path: impl AsRef<Path>) -> MetaResult<Self> {
        let path = path.as_ref();
        let db = Self::open_readonly(path)?;
        let engine = Self {
            db: None,
            read_only_db: Some(Arc::new(db)),
            metadata_path: path.to_path_buf(),
            tier_capture: Default::default(),
            local_storage_compaction: Mutex::default(),
            local_event_log_prune: Mutex::default(),
            local_storage_page_stats: Mutex::default(),
            local_storage_page_stats_refresh: Mutex::default(),
            write_metrics: Arc::new(MetadataWriteMetrics::default()),
            relaxed_durability: None,
            write_txn_lock: Arc::new(Mutex::new(())),
            scratch_mutation_lock: Mutex::new(()),
            scratch_replay_merge_generation: std::sync::atomic::AtomicU64::new(0),
            scratch_index: RwLock::new(scratch::ScratchIndex::default()),
            scratch_cache_dir: RwLock::new(None),
            settings_cache: Mutex::default(),
            invalidation_journal: Mutex::default(),
            invalidation_notify: Arc::new(tokio::sync::Notify::new()),
            publication_progress: Arc::default(),
            #[cfg(test)]
            allocator_state_write_hook: Mutex::new(None),
        };
        engine.refresh_scratch_index()?;
        Ok(engine)
    }

    /// Initialize a fresh filesystem with root inode.
    /// `uid` and `gid` are used as the owner of the root directory.
    pub fn init_root(&self, uid: u32, gid: u32) -> MetaResult<()> {
        if self.get_attr(ROOT_INO).is_ok() {
            debug!("root inode already exists, skipping init");
            return Ok(());
        }

        self.set_counter(counters::NEXT_INODE, ROOT_INO + 1)?;
        self.set_counter(counters::TOTAL_INODES, 1)?;
        self.set_counter(counters::USED_SPACE, 0)?;

        let root = InodeAttr::new_dir(ROOT_INO, ROOT_INO, uid, gid, 0o755);
        self.set_attr(&root)?;
        debug!("initialized root inode with uid={}, gid={}", uid, gid);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn write_counters<T, F>(&self, f: F) -> MetaResult<T>
    where
        F: FnOnce(&CounterWriteTransaction<'_>) -> MetaResult<T>,
    {
        let txn = self.begin_write_txn()?;
        let counters = CounterWriteTransaction { txn: &txn };
        let out = f(&counters)?;
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(out)
    }

    pub(crate) fn flush_local_metadata(&self) -> MetaResult<()> {
        let Some(runtime) = self.relaxed_durability.as_deref() else {
            return Ok(());
        };
        if runtime.state.pending.load(Ordering::Acquire)
            && relaxed_barrier_due(&runtime.state)
            && let Some(db) = self.db.as_ref()
        {
            immediate_metadata_barrier(db, &self.write_txn_lock, Some(&runtime.state))?;
        }
        Ok(())
    }

    pub(crate) fn sync_local_metadata(&self) -> MetaResult<()> {
        let Some(db) = self.db.as_ref() else {
            return Ok(());
        };
        immediate_metadata_barrier(
            db,
            &self.write_txn_lock,
            self.relaxed_durability
                .as_deref()
                .map(|runtime| runtime.state.as_ref()),
        )
    }

    #[cfg(test)]
    fn open_relaxed_for_test(path: impl AsRef<Path>) -> Self {
        Self::open_relaxed_with_interval_for_test(
            path,
            Duration::from_millis(REDB_VOLATILE_DURABILITY_BARRIER_INTERVAL_MS),
        )
    }

    #[cfg(test)]
    pub(crate) fn open_relaxed_with_interval_for_test(
        path: impl AsRef<Path>,
        interval: Duration,
    ) -> Self {
        Self::open_with_relaxed_interval(path, interval, false)
            .expect("open relaxed redb test engine")
    }

    #[cfg(test)]
    fn relaxed_pending_for_test(&self) -> bool {
        self.relaxed_durability
            .as_ref()
            .is_some_and(|runtime| runtime.state.pending.load(Ordering::Acquire))
    }

    #[cfg(test)]
    fn immediate_barriers_for_test(&self) -> u64 {
        self.relaxed_durability.as_ref().map_or(0, |runtime| {
            runtime.state.immediate_barriers.load(Ordering::Relaxed)
        })
    }

    #[cfg(test)]
    fn make_relaxed_barrier_due_for_test(&self) {
        if let Some(runtime) = &self.relaxed_durability {
            runtime.state.next_barrier_ms.store(0, Ordering::Release);
        }
    }

    #[cfg(test)]
    pub(crate) fn fail_next_barrier_for_test(&self) {
        if let Some(runtime) = &self.relaxed_durability {
            runtime
                .state
                .fail_next_barrier
                .store(true, Ordering::Release);
        }
    }

    #[cfg(test)]
    fn notify_before_barrier_lock_for_test(&self, reached: std::sync::mpsc::SyncSender<()>) {
        if let Some(runtime) = &self.relaxed_durability {
            *runtime
                .state
                .before_barrier_lock
                .lock()
                .expect("barrier lock hook lock") = Some(reached);
        }
    }

    #[cfg(test)]
    fn pause_after_barrier_commit_for_test(
        &self,
        reached: std::sync::mpsc::SyncSender<()>,
        resume: std::sync::mpsc::Receiver<()>,
    ) {
        if let Some(runtime) = &self.relaxed_durability {
            *runtime
                .state
                .after_barrier_commit
                .lock()
                .expect("barrier hook lock") = Some((reached, resume));
        }
    }
}

mod acl;
mod allocator_state;
mod chunk_state;
mod format;
mod gc;
mod inodes;
mod volume_settings;
pub(crate) use inodes::PendingRecoveryDentry;
mod namespace;
mod namespace_merge;
mod payload_objects;
mod recovery;
mod replication;
pub(crate) use replication::ReplayLocalJournal;
#[cfg(all(test, feature = "postgres"))]
pub(crate) use replication::take_pending_serving_replays;
#[cfg(all(test, feature = "postgres"))]
pub(crate) use tests::take_case_fallback_merged_scans;
#[cfg(test)]
impl RedbMetaEngine {
    /// Overwrites an inode's local row with undecodable bytes (poison-entry tests).
    pub(crate) fn corrupt_inode_row_for_test(&self, ino: Ino) {
        let txn = self.begin_write_txn().expect("begin write");
        txn.open_table(layout::INODES_TABLE)
            .expect("open inodes")
            .insert(ino, &[0xff_u8, 0xff, 0xff][..])
            .expect("corrupt inode row");
        txn.commit().expect("commit corruption");
    }

    /// Inserts synthetic failing deferred-delete entries for sweep fairness tests.
    pub(crate) fn insert_failing_deferred_deletes_for_test(&self, inos: &[Ino]) {
        let txn = self.begin_write_txn().expect("begin write");
        {
            let mut deferred = txn
                .open_table(layout::DEFERRED_DELETES_TABLE)
                .expect("open deferred deletes");
            let mut inodes = txn.open_table(layout::INODES_TABLE).expect("open inodes");
            for &ino in inos {
                let record = DeferredDeleteRecord {
                    ino,
                    parent: ROOT_INO,
                    name: format!("poison-{ino}").into_bytes(),
                    created_at: 0,
                };
                let bytes = encode(&record).expect("encode deferred");
                deferred
                    .insert(ino, bytes.as_slice())
                    .expect("insert deferred");
                inodes
                    .insert(ino, &[0xff_u8, 0xff, 0xff][..])
                    .expect("insert corrupt inode");
            }
        }
        txn.commit().expect("commit failing deferred deletes");
    }
}
mod scratch;
pub(crate) use scratch::ScratchReconciliationOutcome;
mod snapshots;
mod symlink;
mod tier_policy;
mod txn;
mod upload_ledger;
mod xattr;

impl MetaEngineCore for RedbMetaEngine {
    fn tier_policy_store(&self) -> Option<&dyn crate::tier::TierPolicyStore> {
        if self.read_only_db.is_some()
            || self
                .get_format_info()
                .ok()?
                .metadata
                .backend
                .is_shared_remote()
        {
            return None;
        }
        Some(self)
    }
    fn create_scratch_entry(&self, parent: Ino, name: &[u8], attr: &InodeAttr) -> MetaResult<()> {
        self.insert_scratch_entry(parent, name, attr)
    }

    fn create_scratch_symlink(
        &self,
        parent: Ino,
        name: &[u8],
        target: &[u8],
        attr: &InodeAttr,
    ) -> MetaResult<()> {
        self.insert_scratch_symlink(parent, name, target, attr)
    }

    fn lookup_scratch_entry(&self, parent: Ino, name: &[u8]) -> MetaResult<Option<Ino>> {
        self.read_scratch_dentry(parent, name)
    }

    fn readdir_scratch(&self, parent: Ino) -> MetaResult<Vec<(Vec<u8>, InodeAttr)>> {
        self.list_scratch_children(parent)
    }

    fn has_scratch_children(&self, parent: Ino) -> MetaResult<bool> {
        self.scratch_parent_has_children(parent)
    }

    fn get_scratch_attr(&self, ino: Ino) -> MetaResult<InodeAttr> {
        self.read_scratch_attr(ino)
    }

    fn set_scratch_attr(&self, attr: &InodeAttr) -> MetaResult<()> {
        self.update_scratch_attr(attr)
    }

    fn truncate_scratch(&self, ino: Ino, new_size: u64, attr: &InodeAttr) -> MetaResult<Vec<u64>> {
        self.truncate_scratch_file(ino, new_size, attr)
    }

    fn commit_scratch_overlay_with_times(
        &self,
        ino: Ino,
        chunks: &[(crate::schema::ChunkId, Vec<crate::schema::SliceRecord>)],
        times: Option<(i64, i64)>,
    ) -> MetaResult<Vec<u64>> {
        self.replace_scratch_overlay(ino, chunks, times)
    }

    fn get_scratch_overlay(
        &self,
        ino: Ino,
        chunk: crate::schema::ChunkId,
    ) -> MetaResult<Option<crate::schema::RegularFileChunkState>> {
        self.read_scratch_overlay(ino, chunk)
    }

    fn lookup_scratch_slices(
        &self,
        ino: Ino,
        offset: u64,
        length: u64,
    ) -> MetaResult<Vec<ResolvedSliceSpan>> {
        self.read_scratch_slices(ino, offset, length)
    }

    fn get_scratch_symlink_target(&self, ino: Ino) -> MetaResult<Vec<u8>> {
        self.read_scratch_symlink_target(ino)
    }

    fn unlink_scratch_entry(
        &self,
        parent: Ino,
        name: &[u8],
        keep_open_inode: bool,
    ) -> MetaResult<(InodeAttr, Vec<u64>)> {
        self.remove_scratch_entry(parent, name, keep_open_inode, None)
    }

    fn clean_scratch_entry(
        &self,
        parent: Ino,
        name: &[u8],
        expected_ino: Ino,
        kind: FileType,
        mtime_cutoff: Option<i64>,
    ) -> MetaResult<(InodeAttr, Vec<u64>)> {
        let expected = Some((expected_ino, mtime_cutoff));
        if kind == FileType::Directory {
            self.remove_scratch_dir(parent, name, expected)
                .map(|attr| (attr, Vec::new()))
        } else {
            self.remove_scratch_entry(parent, name, false, expected)
        }
    }

    fn finalize_orphan_scratch_inode(&self, ino: Ino) -> MetaResult<Vec<u64>> {
        self.cleanup_orphan_scratch_inode(ino)
    }

    fn rmdir_scratch_entry(&self, parent: Ino, name: &[u8]) -> MetaResult<InodeAttr> {
        self.remove_scratch_dir(parent, name, None)
    }

    fn rename_scratch_entry(
        &self,
        parent: Ino,
        name: &[u8],
        new_parent: Ino,
        new_name: &[u8],
        replace_if_exists: bool,
        keep_displaced_open: bool,
    ) -> MetaResult<ScratchRenameResult> {
        self.move_scratch_entry(
            parent,
            name,
            new_parent,
            new_name,
            replace_if_exists,
            keep_displaced_open,
        )
    }

    fn demote_scratch_entry(
        &self,
        source: (Ino, &[u8]),
        target: (Ino, &[u8]),
        plan: &crate::engine::ScratchDemotion,
    ) -> MetaResult<crate::engine::ScratchRenameResult> {
        self.demote_scratch(source, target, plan)
    }

    fn promote_scratch_entry(
        &self,
        source: (Ino, &[u8]),
        target: (Ino, &[u8]),
        ino: Ino,
        frozen: &HashSet<Ino>,
        replace: bool,
    ) -> MetaResult<(RenameAtomicResult, Vec<InodeAttr>)> {
        self.promote_scratch(source, target, ino, frozen, replace)
    }

    fn list_tracked_parent_scratch_entries(&self) -> MetaResult<Vec<(Ino, Vec<u8>, InodeAttr)>> {
        self.list_tracked_parent_scratch_entries_inner()
    }

    fn scratch_replay_merge_generation(&self) -> u64 {
        self.scratch_replay_merge_generation
            .load(std::sync::atomic::Ordering::Acquire)
    }

    fn promote_scratch_in_place(
        &self,
        parent: Ino,
        name: &[u8],
        ino: Ino,
        frozen: &HashSet<Ino>,
        kept_scratch: &HashSet<Ino>,
        conflict_client: Option<&str>,
    ) -> MetaResult<ScratchAutoPromoteResult> {
        self.promote_scratch_in_place_inner(
            parent,
            name,
            ino,
            frozen,
            kept_scratch,
            conflict_client,
        )
    }

    fn set_scratch_xattr(&self, ino: Ino, name: &[u8], value: &[u8]) -> MetaResult<()> {
        self.write_scratch_xattr(ino, name, value)
    }

    fn set_scratch_xattr_with_flags(
        &self,
        ino: Ino,
        name: &[u8],
        value: &[u8],
        flags: u32,
    ) -> MetaResult<()> {
        self.write_scratch_xattr_with_flags(ino, name, value, flags)
    }

    fn get_scratch_xattr(&self, ino: Ino, name: &[u8]) -> MetaResult<Option<Vec<u8>>> {
        self.read_scratch_xattr(ino, name)
    }

    fn remove_scratch_xattr(&self, ino: Ino, name: &[u8]) -> MetaResult<()> {
        self.delete_scratch_xattr(ino, name)
    }

    fn list_scratch_xattrs(&self, ino: Ino) -> MetaResult<Vec<Vec<u8>>> {
        self.enumerate_scratch_xattrs(ino)
    }

    fn list_scratch_conflicts(&self) -> MetaResult<Vec<ScratchConflictRecord>> {
        self.read_scratch_conflicts()
    }

    fn clear_scratch_conflict(&self, ino: Ino) -> MetaResult<bool> {
        self.delete_scratch_conflict(ino)
    }

    fn list_scratch_orphans(&self) -> MetaResult<Vec<ScratchOrphanRecord>> {
        self.read_scratch_orphans()
    }

    fn restore_scratch_orphan(
        &self,
        timestamp_unix_ms: u64,
        root_old_path: &[u8],
        target_parent: Option<Ino>,
        target_name: Option<&[u8]>,
    ) -> MetaResult<InodeAttr> {
        self.restore_scratch_orphan_entry(
            None,
            timestamp_unix_ms,
            root_old_path,
            target_parent,
            target_name,
        )
    }

    fn record_payload_root(&self, root: &str) -> MetaResult<()> {
        let txn = self.begin_immediate_write_txn()?;
        txn.open_table(SETTINGS_TABLE)
            .map_err(|e| MetaError::Storage(e.to_string()))?
            .insert(format::LAST_PAYLOAD_ROOT, root.as_bytes())?;
        txn.commit().map_err(|e| MetaError::Storage(e.to_string()))
    }

    fn set_scratch_cache_dir(&self, cache_dir: PathBuf) -> MetaResult<()> {
        self.configure_scratch_cache_dir(cache_dir)
    }

    fn scratch_orphans_dir(&self) -> MetaResult<PathBuf> {
        Ok(self.resolved_scratch_orphans_dir())
    }

    fn inspect_scratch_consistency(&self) -> MetaResult<ScratchConsistencyReport> {
        self.inspect_scratch_consistency_inner()
    }

    fn repair_scratch_consistency(&self) -> MetaResult<ScratchConsistencyRepairSummary> {
        self.repair_scratch_consistency_inner()
    }

    fn load_ignore_rules_cache(&self) -> MetaResult<Option<Vec<u8>>> {
        let txn = self.begin_read_txn()?;
        let table = match txn.open_table(IGNORE_RULES_CACHE) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(error) => return Err(MetaError::Storage(error.to_string())),
        };
        Ok(table
            .get(0)
            .map_err(|error| MetaError::Storage(error.to_string()))?
            .map(|row| row.value().to_vec()))
    }

    fn store_ignore_rules_cache(&self, snapshot: &[u8]) -> MetaResult<()> {
        let txn = self.begin_immediate_write_txn()?;
        txn.open_table(IGNORE_RULES_CACHE)
            .map_err(|error| MetaError::Storage(error.to_string()))?
            .insert(0, snapshot)
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        txn.commit()
    }

    fn metadata_write_observability(&self) -> MetadataWriteObservability {
        self.write_metrics.snapshot()
    }

    fn try_acquire_global_janitor_lock(&self) -> MetaResult<bool> {
        Ok(true)
    }

    fn release_global_janitor_lock(&self) -> MetaResult<()> {
        Ok(())
    }

    fn get_global_snapshot_pins(&self) -> MetaResult<HashSet<u64>> {
        Ok(HashSet::new())
    }

    fn acquire_file_lock_lease(
        &self,
        _ino: Ino,
        _kind: HardLockKind,
        _lease_ttl: std::time::Duration,
    ) -> MetaResult<FileLockLeaseAcquireOutcome> {
        Err(MetaError::Storage(
            "file lock leases require postgres metadata backend".to_string(),
        ))
    }

    fn release_file_lock_lease(&self, _ino: Ino) -> MetaResult<FileLockLeaseReleaseOutcome> {
        Err(MetaError::Storage(
            "file lock leases require postgres metadata backend".to_string(),
        ))
    }

    fn renew_file_lock_lease(
        &self,
        _ino: Ino,
        _lease_ttl: std::time::Duration,
    ) -> MetaResult<FileLockLeaseRenewOutcome> {
        Err(MetaError::Storage(
            "file lock leases require postgres metadata backend".to_string(),
        ))
    }

    fn current_file_lock_lease(&self, _ino: Ino) -> MetaResult<Option<FileLockLease>> {
        Ok(None)
    }

    fn known_file_lock_lease(&self, _ino: Ino) -> Option<FileLockLease> {
        None
    }
}

impl UploadedFragmentLedger for RedbMetaEngine {
    fn fragment_ledger_volume_id(&self) -> MetaResult<crate::snapshot::VolumeId> {
        // redb-only mounts have no shared PostgreSQL volume identity.
        Ok(0)
    }

    fn claim_uploaded_fragment_reconciliation(
        &self,
        _owner: &str,
    ) -> MetaResult<Vec<crate::snapshot_ports::UploadedFragmentReconciliationClaim>> {
        Ok(Vec::new())
    }

    fn finish_uploaded_fragment_reconciliation(
        &self,
        _owner: &str,
        _claim: &crate::snapshot_ports::UploadedFragmentReconciliationClaim,
        _outcome: crate::snapshot_ports::UploadedFragmentReconciliationOutcome,
    ) -> MetaResult<()> {
        Ok(())
    }

    fn claim_uploaded_object_deletion(
        &self,
        _object_id: u64,
        _owner: &str,
    ) -> MetaResult<crate::snapshot_ports::UploadedObjectDeletionClaim> {
        Ok(crate::snapshot_ports::UploadedObjectDeletionClaim::Untracked)
    }

    fn finish_uploaded_object_deletion(
        &self,
        _object_id: u64,
        _owner: &str,
        _fencing_token: i64,
        _outcome: crate::snapshot_ports::UploadedObjectDeletionOutcome,
    ) -> MetaResult<()> {
        Ok(())
    }

    fn begin_fragment_upload(&self, _entry: &UploadedFragmentLedgerEntry) -> MetaResult<()> {
        // CONTEXT: redb-only mounts have no shared PostgreSQL authority; the
        // existing local upload lifecycle remains their source of truth.
        Ok(())
    }

    fn confirm_fragment_uploaded(&self, _entry: &UploadedFragmentLedgerEntry) -> MetaResult<()> {
        Ok(())
    }
}

#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests;
