//! Current persistent local payload object runtime.
//!
//! This module defines:
//! - the non-mutating detection contract for the current layout state;
//! - the active local payload backend backed by a file-per-object
//!   payload store plus redb lifecycle index.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::{Condvar, Mutex, MutexGuard};
use tracing::{debug, warn};
use xxhash_rust::xxh64::Xxh64;

#[path = "disk_pressure.rs"]
mod disk_pressure;
pub use disk_pressure::PhysicalSpaceStatus;

use crate::local::{
    CorruptEvictionOutcome, LocalPayloadBackend, LocalPayloadBackendError,
    LocalPayloadLifecycleState, LocalPayloadObjectStats, LocalPayloadOrigin, LocalPayloadPut,
    LocalPayloadStorageStats, LocalPayloadUploadState, ObservedPayload, PayloadCleanup,
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum BatchPutMode {
    Normal,
    Stage,
    Scratch,
}

pub(crate) const PAYLOAD_MUTATION_STRIPES: usize = 64;
/// Upper bound on payloads removed under one set of mutation stripes.
pub const PAYLOAD_REMOVAL_CHUNK_OBJECTS: usize = 32;

/// Cache index (redb) backing store for the local payload runtime.
#[path = "payload_index.rs"]
pub mod cache_index;
/// Cache eviction and budget-governor implementation for the local payload runtime.
#[path = "payload_eviction.rs"]
pub mod eviction;
/// File-per-object payload store implementation for the local payload runtime.
#[path = "payload_store.rs"]
pub mod file_payload_store;
/// Local payload layout contract (paths, sharding, marker files).
#[path = "payload_layout.rs"]
pub mod layout;
/// Platform-specific helpers used by the local payload runtime.
#[path = "payload_platform.rs"]
pub mod platform;

/// Read (available bytes, total bytes) for the filesystem containing an
/// existing cache path without opening or provisioning a payload runtime.
pub fn filesystem_space(path: &Path) -> io::Result<(u64, u64)> {
    let space = platform::filesystem_space(path)?;
    Ok((space.available_bytes, space.total_bytes))
}
/// Startup reconciliation logic for repairing on-disk cache artifacts.
#[path = "startup_recovery.rs"]
pub mod reconcile;

pub use cache_index::{
    CacheIndex, CacheIndexEntry, CacheIndexError, CacheIndexStats, CacheIndexUpsert,
    DirtyReplayEntry, EvictionCandidateEntry, ScrubCursor,
};
use eviction::{CacheBudgetGovernor, EVICTION_CANDIDATE_PAGE_SIZE, EVICTION_DELETE_BATCH_SIZE};
pub use file_payload_store::{FilePayloadStore, FilePayloadStoreError, PayloadBatchEntry};
pub use layout::{
    LOCAL_PAYLOAD_BATCH_INTENT_DIR, LOCAL_PAYLOAD_BATCH_INTENT_FILE_EXTENSION,
    LOCAL_PAYLOAD_OBJECT_SHARD_COUNT, LOCAL_PAYLOAD_REDB_INDEX_FILE, LocalPayloadLayout,
};
pub use reconcile::{LocalPayloadStartupReconcileError, LocalPayloadStartupReconcileReport};
use reconcile::{LocalPayloadStartupReconcileMode, reconcile_startup_state};

impl From<&CacheIndexEntry> for ObservedPayload {
    fn from(entry: &CacheIndexEntry) -> Self {
        Self {
            object_id: entry.object_id,
            xxh64: entry.xxh64,
            payload_len: entry.payload_len,
            lifecycle: entry.lifecycle,
            access_order: entry.access_order,
        }
    }
}

const ACCESS_TOUCH_MIN_INTERVAL: Duration = Duration::from_secs(60);
const ACCESS_TOUCH_BATCH_SIZE: usize = 128;
#[cfg(not(test))]
const ACCESS_TOUCH_FLUSH_INTERVAL: Duration = Duration::from_millis(250);
#[cfg(test)]
const ACCESS_TOUCH_FLUSH_INTERVAL: Duration = Duration::ZERO;
/// Wake-up cadence of the background access-touch flusher.
const ACCESS_TOUCH_FLUSHER_TICK: Duration = Duration::from_millis(250);
const ACCESS_TOUCH_RETRY_BASE_BACKOFF_MS: u64 = 10;
const ACCESS_TOUCH_RETRY_MAX_EXPONENT: u8 = 8;
const DIRTY_ORPHAN_PRUNE_MIN_INTERVAL: Duration = Duration::from_secs(30);
const LOW_SPACE_UPLOAD_DRAIN_WAIT: Duration = Duration::from_millis(25);
const LOW_SPACE_UPLOAD_DRAIN_PROGRESS_RETRIES: usize = 4;

/// Backend kind available on the runtime path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalPayloadBackendKind {
    /// Current on-disk local payload runtime layout (file-per-object store + redb index).
    Current,
}

impl LocalPayloadBackendKind {
    /// Stable string identifier for the backend kind (used for diagnostics / telemetry).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Current => "local-payload-runtime",
        }
    }
}

impl fmt::Display for LocalPayloadBackendKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Detection snapshot for a per-volume cache root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalPayloadRuntimeDetection {
    /// The derived layout paths rooted under the cache root.
    pub layout: LocalPayloadLayout,
    /// Whether the redb index file exists.
    pub index_exists: bool,
    /// Whether the payload objects directory exists.
    pub payload_objects_dir_exists: bool,
    /// Whether the upload-stage objects directory exists.
    pub upload_objects_dir_exists: bool,
    /// Whether the temporary directory exists.
    pub tmp_dir_exists: bool,
    /// Whether the index directory exists.
    pub index_dir_exists: bool,
}

impl LocalPayloadRuntimeDetection {
    /// Returns `true` when any runtime layout component is present under the cache root.
    pub fn has_runtime_layout(&self) -> bool {
        self.index_exists
            || self.payload_objects_dir_exists
            || self.upload_objects_dir_exists
            || self.tmp_dir_exists
            || self.index_dir_exists
    }

    /// Returns `true` when the cache root contains a complete runtime layout.
    pub const fn has_complete_runtime_layout(&self) -> bool {
        !self.needs_runtime_provisioning()
    }

    /// Returns `true` when runtime provisioning is required (one or more required dirs missing).
    pub const fn needs_runtime_provisioning(&self) -> bool {
        !self.payload_objects_dir_exists
            || !self.upload_objects_dir_exists
            || !self.tmp_dir_exists
            || !self.index_dir_exists
    }

    /// Returns the backend kind if the cache root contains a complete runtime layout.
    pub fn runtime_backend(&self) -> Option<LocalPayloadBackendKind> {
        if !self.has_complete_runtime_layout() {
            None
        } else {
            Some(LocalPayloadBackendKind::Current)
        }
    }
}

/// Detect backend contracts for a per-volume cache root.
pub fn detect_cache_backends(cache_root: &Path) -> io::Result<LocalPayloadRuntimeDetection> {
    let layout = LocalPayloadLayout::from_cache_root(cache_root);
    let index_exists = layout.redb_index_path.try_exists()?;
    let payload_objects_dir_exists = layout.payload_objects_dir.try_exists()?;
    let upload_objects_dir_exists = layout.upload_stage_objects_dir.try_exists()?;
    let tmp_dir_exists = layout.tmp_dir.try_exists()?;
    let index_dir_exists = layout.index_dir.try_exists()?;
    Ok(LocalPayloadRuntimeDetection {
        layout,
        index_exists,
        payload_objects_dir_exists,
        upload_objects_dir_exists,
        tmp_dir_exists,
        index_dir_exists,
    })
}

/// Configuration for opening the current local payload object backend.
#[derive(Debug, Clone)]
pub struct LocalPayloadBackendConfig {
    /// Root directory for the local payload cache runtime (per-volume cache root).
    pub cache_root: PathBuf,
    /// Stable UUID identifying the mounted volume (used in on-disk markers and diagnostics).
    pub volume_uuid: [u8; 16],
}

/// Payload-store sync cadence policy for the current local payload object backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LocalPayloadSyncMode {
    /// Keep per-write file+directory barriers at payload commit time.
    #[default]
    Durable,
    /// Skip payload-store fsync/dirsync barriers; throughput-first and not crash-safe.
    Fast,
}

/// Payload-store data write policy for the current local payload object backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LocalPayloadWriteMode {
    /// Use the platform's normal buffered file writes.
    #[default]
    Buffered,
    /// Prefer Windows unbuffered writes for aligned full payload objects, with
    /// buffered fallback for payloads that do not satisfy direct-I/O rules.
    UnbufferedFast,
}

impl LocalPayloadWriteMode {
    /// Default write mode for mounted filesystem paths.
    pub const fn default_for_mount_path() -> Self {
        // Buffered writes keep newly materialized payloads in the OS cache for
        // immediate reads through the mount and shell file managers.
        Self::Buffered
    }
}

/// Payload-store data read policy for the current local payload object backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LocalPayloadReadMode {
    /// Use the platform's normal buffered file reads.
    #[default]
    Buffered,
    /// Avoid the platform cache for internal payload reads when supported.
    /// Windows requires aligned direct-I/O ranges; macOS uses `F_NOCACHE`.
    Unbuffered,
}

impl LocalPayloadReadMode {
    /// Default read mode for mounted filesystem paths.
    pub const fn default_for_mount_path() -> Self {
        // The mounted file already has a kernel page cache. Caching backing
        // payload files too duplicates every read in memory; on Windows the
        // duplicate payload pages evict the mounted file's cached pages, so
        // repeat reads of large files fall back to callbacks.
        if cfg!(any(target_os = "macos", windows)) {
            Self::Unbuffered
        } else {
            Self::Buffered
        }
    }
}

/// Errors returned while opening the current local payload object backend.
#[derive(Debug, thiserror::Error)]
pub enum LocalPayloadBackendOpenError {
    /// An underlying I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    /// The cache root is missing one or more required runtime layout components.
    #[error("local payload object runtime layout under '{cache_root}' is incomplete")]
    IncompleteRuntimeLayout {
        /// Cache root that is missing required runtime layout pieces.
        cache_root: PathBuf,
    },
    /// Opening the redb cache index failed.
    #[error("failed to open local payload index at '{path}': {source}")]
    OpenCacheIndex {
        /// Path to the redb index file that could not be opened.
        path: PathBuf,
        /// Underlying redb/open index error.
        #[source]
        source: CacheIndexError,
    },
    /// Opening the payload store failed.
    #[error("failed to open local payload payload store at '{cache_root}': {source}")]
    OpenPayloadStore {
        /// Cache root that contains the local payload store.
        cache_root: PathBuf,
        /// Underlying payload store open error.
        #[source]
        source: FilePayloadStoreError,
    },
    /// Startup reconciliation of the runtime state failed.
    #[error("failed to reconcile local payload startup state under '{cache_root}': {source}")]
    StartupReconcile {
        /// Cache root whose startup state was being reconciled.
        cache_root: PathBuf,
        /// Underlying startup reconciliation error.
        #[source]
        source: LocalPayloadStartupReconcileError,
    },
}

impl LocalPayloadBackendOpenError {
    /// Returns `true` for ordinary lock contention, which can clear when the other handle closes.
    pub fn is_transient_open_lock_conflict(&self) -> bool {
        match self {
            Self::OpenCacheIndex { source, .. } => source.is_database_busy(),
            _ => false,
        }
    }
}

/// Runtime pin counts plus the evictable index bytes each pin currently hides.
///
/// The hidden bytes are refreshed whenever a pinned object's index row changes,
/// so storage stats read one counter instead of probing every pinned object.
#[derive(Debug, Default)]
struct RuntimePins {
    objects: HashMap<u64, RuntimePin>,
    evictable_bytes: u64,
}

#[derive(Debug, Default)]
struct RuntimePin {
    count: usize,
    evictable_bytes: u64,
}

impl RuntimePins {
    fn contains(&self, object_id: u64) -> bool {
        self.objects.contains_key(&object_id)
    }

    /// Returns whether this is the object's first pin.
    fn pin(&mut self, object_id: u64) -> bool {
        let pin = self.objects.entry(object_id).or_default();
        pin.count = pin.count.saturating_add(1);
        pin.count == 1
    }

    fn unpin(&mut self, object_id: u64) {
        let std::collections::hash_map::Entry::Occupied(mut entry) = self.objects.entry(object_id)
        else {
            return;
        };
        let pin = entry.get_mut();
        pin.count = pin.count.saturating_sub(1);
        if pin.count == 0 {
            self.evictable_bytes = self.evictable_bytes.saturating_sub(pin.evictable_bytes);
            entry.remove();
        }
    }

    fn forget(&mut self, object_id: u64) {
        if let Some(pin) = self.objects.remove(&object_id) {
            self.evictable_bytes = self.evictable_bytes.saturating_sub(pin.evictable_bytes);
        }
    }

    fn set_evictable_bytes(&mut self, object_id: u64, bytes: u64) {
        if let Some(pin) = self.objects.get_mut(&object_id) {
            self.evictable_bytes = self
                .evictable_bytes
                .saturating_sub(pin.evictable_bytes)
                .saturating_add(bytes);
            pin.evictable_bytes = bytes;
        }
    }
}

#[derive(Debug, Default)]
struct BudgetReservations {
    bytes: u64,
    release_epoch: u64,
}

struct PutReservation<'a> {
    runtime: &'a LocalPayloadBackendRuntime,
    bytes: u64,
    committed: Option<(u64, u64)>,
}

impl Drop for PutReservation<'_> {
    fn drop(&mut self) {
        if self.bytes != 0 {
            let mut reserved = self.runtime.budget_reservations.lock();
            reserved.bytes -= self.bytes;
            // A released reservation may now be visible only in the index.
            reserved.release_epoch = reserved.release_epoch.wrapping_add(1);
        }
    }
}

impl PutReservation<'_> {
    fn admit(
        &mut self,
        bytes: u64,
        download: Option<u64>,
    ) -> Result<bool, LocalPayloadBackendError> {
        let runtime = self.runtime;
        let governor = runtime.budget_governor;
        let Some(budget) = governor.budget_bytes() else {
            return Ok(true);
        };
        let mut attempted_reclaim = false;
        loop {
            let mut reserved = runtime.budget_reservations.lock();
            let epoch = reserved.release_epoch;
            // Reuse one index snapshot across batch entries. If a put finished
            // during the read, retry before combining it with live reservations.
            let Some((_, committed)) = self.committed.filter(|(seen, _)| *seen == epoch) else {
                drop(reserved);
                self.committed = Some((epoch, runtime.index.stats()?.budgeted_bytes()));
                continue;
            };
            let incoming = reserved.bytes.saturating_add(bytes);
            let Some(target) = governor.target_before_insert(committed, incoming) else {
                reserved.bytes = incoming;
                self.bytes += bytes;
                return Ok(true);
            };
            let used = committed.saturating_add(reserved.bytes);
            drop(reserved);

            // No eviction or upload can reclaim another in-flight write.
            if incoming > budget || attempted_reclaim {
                if let Some(object_id) = download {
                    warn!(
                        object_id,
                        payload_len = bytes,
                        current_bytes = used,
                        budget_bytes = budget,
                        "local payload runtime skipped evictable put under hard pressure"
                    );
                    return Ok(false);
                }
                return Err(LocalPayloadBackendError::CapacityExhausted {
                    needed: bytes,
                    free: governor.free_bytes(used),
                });
            }

            let mut current = runtime.evict_to_target_bytes(target, "put")?;
            if download.is_none() {
                current = runtime
                    .retry_non_evictable_put_after_upload_drain(target, incoming, current)?;
            }
            self.committed = Some((epoch, current));
            attempted_reclaim = true;
        }
    }
}

/// Current local backend backed by file-per-object payload files and redb index.
#[derive(Debug)]
pub struct LocalPayloadBackendRuntime {
    layout: LocalPayloadLayout,
    volume_uuid: [u8; 16],
    index: Arc<CacheIndex>,
    payload_store: FilePayloadStore,
    budget_governor: CacheBudgetGovernor,
    budget_reservations: Mutex<BudgetReservations>,
    eviction_pass_lock: Mutex<()>,
    disk_pressure: Mutex<disk_pressure::DiskPressureState>,
    disk_pressure_refresh_requested: AtomicBool,
    payload_mutation_gates: [Mutex<()>; PAYLOAD_MUTATION_STRIPES],
    runtime_pinned: Mutex<RuntimePins>,
    #[cfg(test)]
    before_eviction: Mutex<Option<fn(&Self)>>,
    eviction_scan_visited_rows: AtomicU64,
    eviction_scan_skipped_non_evictable: AtomicU64,
    access_touch: AccessTouchFlusher,
    last_dirty_orphan_prune_at: Mutex<Instant>,
    dirty_validation_in_progress: AtomicBool,
    storage_state_epoch: Mutex<u64>,
    storage_state_changed: Condvar,
    low_space_progress_waits: AtomicU64,
    low_space_exhausted_waits: AtomicU64,
    #[cfg(test)]
    low_space_wait_started: Mutex<Option<std::sync::Arc<std::sync::Barrier>>>,
    #[cfg(test)]
    low_space_wait_probe: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    #[cfg(test)]
    low_space_wait_timeout: Mutex<Duration>,
    #[cfg(test)]
    stop_next_put_before_index: AtomicBool,
    #[cfg(test)]
    rollback_after_absence: Mutex<
        Option<(
            std::sync::mpsc::SyncSender<()>,
            std::sync::mpsc::Receiver<()>,
        )>,
    >,
    #[cfg(test)]
    payload_gate_probe: Mutex<Option<std::sync::mpsc::SyncSender<bool>>>,
    #[cfg(test)]
    pause_after_corrupt_check: Mutex<
        Option<(
            std::sync::mpsc::SyncSender<()>,
            std::sync::mpsc::Receiver<()>,
        )>,
    >,
    #[cfg(test)]
    pause_after_removal_chunk: Mutex<
        Option<(
            std::sync::mpsc::SyncSender<()>,
            std::sync::mpsc::Receiver<()>,
        )>,
    >,
}

struct DirtyValidationGuard<'a> {
    backend: &'a LocalPayloadBackendRuntime,
}

impl Drop for DirtyValidationGuard<'_> {
    fn drop(&mut self) {
        self.backend
            .dirty_validation_in_progress
            .store(false, Ordering::Release);
    }
}

impl Drop for LocalPayloadBackendRuntime {
    fn drop(&mut self) {
        // Join the flusher before the final flush so no background commit can
        // outlive this backend or race the redb database being reopened.
        self.access_touch.stop_and_join();
        self.flush_access_touches(true, "drop");
    }
}

impl LocalPayloadBackendRuntime {
    /// Runs only the cache-budget eviction pass of background pressure
    /// maintenance. Unlike `run_pressure_maintenance`, this never samples
    /// native filesystem space, so its outcome does not depend on host disk usage.
    fn run_budget_pressure_maintenance(&self) -> Result<(), LocalPayloadBackendError> {
        self.flush_access_touches(true, "run_pressure_maintenance");
        let stats = self.index.stats()?;
        if let Some(target_bytes) = self
            .budget_governor
            .background_target(stats.budgeted_bytes())
        {
            match self.try_evict_to_target_bytes(target_bytes, "run_pressure_maintenance")? {
                Some(current_bytes) => {
                    debug!(
                        current_bytes,
                        target_bytes,
                        "local payload runtime background pressure maintenance eviction pass completed"
                    );
                }
                None => {
                    debug!(
                        target_bytes,
                        "local payload runtime background pressure maintenance skipped because another eviction pass is in progress"
                    );
                }
            }
        }
        Ok(())
    }

    /// Budget-only maintenance for tests whose assertions must not depend on
    /// host free space; fails if the pass queries native filesystem space.
    #[cfg(test)]
    pub(crate) fn run_budget_pressure_maintenance_for_test(
        &self,
    ) -> Result<(), LocalPayloadBackendError> {
        let queries = || platform::FILESYSTEM_SPACE_QUERIES.with(std::cell::Cell::get);
        let before = queries();
        let result = self.run_budget_pressure_maintenance();
        assert_eq!(
            queries(),
            before,
            "budget pressure maintenance must not sample native filesystem space"
        );
        result
    }

    /// Run physical pressure eviction with a synthetic low-space sample.
    #[cfg(feature = "test-utils")]
    pub fn run_low_disk_space_for_test(&self) -> Result<(), LocalPayloadBackendError> {
        self.run_disk_pressure_maintenance(Instant::now(), |_| {
            Ok(platform::FilesystemSpace {
                available_bytes: 0,
                total_bytes: 1 << 30,
            })
        })
    }

    #[cfg(test)]
    fn fail_next_index_write_for_test(&self) {
        self.index.fail_next_write_for_test();
    }

    /// Opens the local payload backend with default settings.
    pub fn open(config: LocalPayloadBackendConfig) -> Result<Self, LocalPayloadBackendOpenError> {
        Self::open_with_budget_and_sync_mode(config, None, LocalPayloadSyncMode::Durable)
    }

    /// Opens the local payload backend with an optional cache budget.
    pub fn open_with_budget(
        config: LocalPayloadBackendConfig,
        cache_budget_bytes: Option<u64>,
    ) -> Result<Self, LocalPayloadBackendOpenError> {
        Self::open_with_budget_and_sync_mode(
            config,
            cache_budget_bytes,
            LocalPayloadSyncMode::Durable,
        )
    }

    /// Opens the local payload backend with explicit budget and sync-mode settings.
    pub fn open_with_budget_and_sync_mode(
        config: LocalPayloadBackendConfig,
        cache_budget_bytes: Option<u64>,
        payload_sync_mode: LocalPayloadSyncMode,
    ) -> Result<Self, LocalPayloadBackendOpenError> {
        Self::open_with_budget_sync_and_write_mode(
            config,
            cache_budget_bytes,
            payload_sync_mode,
            LocalPayloadWriteMode::Buffered,
        )
    }

    /// Opens the local payload backend with explicit budget, sync-mode, and write-mode settings.
    pub fn open_with_budget_sync_and_write_mode(
        config: LocalPayloadBackendConfig,
        cache_budget_bytes: Option<u64>,
        payload_sync_mode: LocalPayloadSyncMode,
        payload_write_mode: LocalPayloadWriteMode,
    ) -> Result<Self, LocalPayloadBackendOpenError> {
        Self::open_with_reconcile_mode(
            config,
            cache_budget_bytes,
            payload_sync_mode,
            payload_write_mode,
            LocalPayloadStartupReconcileMode::from_env(),
        )
    }

    fn open_with_reconcile_mode(
        config: LocalPayloadBackendConfig,
        cache_budget_bytes: Option<u64>,
        payload_sync_mode: LocalPayloadSyncMode,
        payload_write_mode: LocalPayloadWriteMode,
        startup_reconcile_mode: LocalPayloadStartupReconcileMode,
    ) -> Result<Self, LocalPayloadBackendOpenError> {
        let layout = LocalPayloadLayout::from_cache_root(&config.cache_root);
        if !layout.payload_objects_dir.try_exists()?
            || !layout.upload_stage_objects_dir.try_exists()?
            || !layout.tmp_dir.try_exists()?
            || !layout.index_dir.try_exists()?
        {
            return Err(LocalPayloadBackendOpenError::IncompleteRuntimeLayout {
                cache_root: layout.runtime_root.clone(),
            });
        }

        let index = CacheIndex::open(&layout.redb_index_path).map_err(|source| {
            LocalPayloadBackendOpenError::OpenCacheIndex {
                path: layout.redb_index_path.clone(),
                source,
            }
        })?;

        let payload_store = FilePayloadStore::open_with_sync_and_write_mode(
            layout.clone(),
            payload_sync_mode,
            payload_write_mode,
        )
        .map_err(|source| LocalPayloadBackendOpenError::OpenPayloadStore {
            cache_root: layout.runtime_root.clone(),
            source,
        })?;

        let startup_reconcile_report =
            reconcile_startup_state(&layout, &index, startup_reconcile_mode).map_err(|source| {
                LocalPayloadBackendOpenError::StartupReconcile {
                    cache_root: layout.runtime_root.clone(),
                    source,
                }
            })?;
        if !startup_reconcile_report.is_clean() {
            warn!(
                mode = ?startup_reconcile_mode,
                batch_intents_resolved = startup_reconcile_report.batch_intents_resolved,
                temp_files_removed = startup_reconcile_report.temp_files_removed,
                stale_index_entries_removed = startup_reconcile_report.stale_index_entries_removed,
                orphan_payload_files_removed =
                    startup_reconcile_report.orphan_payload_files_removed,
                "local payload runtime startup reconciliation repaired cache artifacts"
            );
        }

        let index = Arc::new(index);
        Ok(Self {
            layout,
            volume_uuid: config.volume_uuid,
            access_touch: AccessTouchFlusher::start(Arc::clone(&index)),
            index,
            payload_store,
            budget_governor: cache_budget_bytes
                .map(CacheBudgetGovernor::bounded)
                .unwrap_or_else(CacheBudgetGovernor::unbounded),
            budget_reservations: Mutex::default(),
            eviction_pass_lock: Mutex::new(()),
            disk_pressure: Mutex::new(disk_pressure::DiskPressureState::default()),
            disk_pressure_refresh_requested: AtomicBool::new(false),
            payload_mutation_gates: std::array::from_fn(|_| Mutex::new(())),
            runtime_pinned: Mutex::new(RuntimePins::default()),
            #[cfg(test)]
            before_eviction: Mutex::new(None),
            eviction_scan_visited_rows: AtomicU64::new(0),
            eviction_scan_skipped_non_evictable: AtomicU64::new(0),
            last_dirty_orphan_prune_at: Mutex::new(
                Instant::now()
                    .checked_sub(DIRTY_ORPHAN_PRUNE_MIN_INTERVAL)
                    .unwrap_or_else(Instant::now),
            ),
            dirty_validation_in_progress: AtomicBool::new(false),
            storage_state_epoch: Mutex::new(0),
            storage_state_changed: Condvar::new(),
            low_space_progress_waits: AtomicU64::new(0),
            low_space_exhausted_waits: AtomicU64::new(0),
            #[cfg(test)]
            low_space_wait_started: Mutex::new(None),
            #[cfg(test)]
            low_space_wait_probe: Mutex::new(None),
            #[cfg(test)]
            low_space_wait_timeout: Mutex::new(LOW_SPACE_UPLOAD_DRAIN_WAIT),
            #[cfg(test)]
            stop_next_put_before_index: AtomicBool::new(false),
            #[cfg(test)]
            rollback_after_absence: Mutex::new(None),
            #[cfg(test)]
            payload_gate_probe: Mutex::new(None),
            #[cfg(test)]
            pause_after_corrupt_check: Mutex::new(None),
            #[cfg(test)]
            pause_after_removal_chunk: Mutex::new(None),
        })
    }

    fn lock_payload_mutations(&self, object_ids: &[u64]) -> Vec<MutexGuard<'_, ()>> {
        // ponytail: 64 stripes can serialize collisions; increase the count if contention is measured.
        let mut stripes = object_ids
            .iter()
            .map(|object_id| *object_id as usize % PAYLOAD_MUTATION_STRIPES)
            .collect::<Vec<_>>();
        stripes.sort_unstable();
        stripes.dedup();
        #[cfg(test)]
        if let Some(probe) = self.payload_gate_probe.lock().take() {
            let blocked = stripes
                .iter()
                .any(|stripe| self.payload_mutation_gates[*stripe].try_lock().is_none());
            let _ = probe.send(blocked);
        }
        stripes
            .into_iter()
            .map(|stripe| self.payload_mutation_gates[stripe].lock())
            .collect()
    }

    fn rollback_failed_index_put(
        &self,
        object_ids: &[u64],
        commit: file_payload_store::PayloadBatchCommit,
    ) -> Result<(), LocalPayloadBackendError> {
        let mut unindexed = Vec::new();
        // An indexed immutable ID remains authoritative when a retry fails.
        for &object_id in object_ids {
            if self.index.get_entry(object_id)?.is_none() {
                unindexed.push(object_id);
            }
        }
        #[cfg(test)]
        if !unindexed.is_empty()
            && let Some((checked, resume)) = self.rollback_after_absence.lock().take()
        {
            let _ = checked.send(());
            let _ = resume.recv_timeout(Duration::from_secs(5));
        }
        self.payload_store
            .rollback_batch(&unindexed, commit)
            .map_err(LocalPayloadBackendError::from)
    }

    fn has_index_entry(&self, object_id: u64) -> bool {
        match self.index.contains(object_id) {
            Ok(present) => present,
            Err(error) => {
                warn!(
                    object_id,
                    error = ?error,
                    "local payload runtime index lookup failed while checking payload presence"
                );
                false
            }
        }
    }

    /// Enqueues an access touch. Foreground reads never flush: the commit runs
    /// on the owned flusher thread (or, if that thread could not be spawned,
    /// inline as a degraded fallback).
    fn touch_access_if_read(&self, object_id: u64, read_len: usize, op: &'static str) {
        if read_len == 0 {
            return;
        }
        let shared = &self.access_touch.shared;
        let flush_inline = {
            let mut pending = shared.pending.lock();
            pending.enqueue(object_id);
            if shared.flusher_running.load(Ordering::Acquire) {
                if pending.request_flush_if_due(Instant::now()) {
                    shared.wake.notify_one();
                }
                None
            } else {
                pending.take_ready_for_flush(false, Instant::now())
            }
        };
        if let Some(pending_ids) = flush_inline {
            shared.flush_ids(pending_ids, op);
        }
    }

    fn remove_orphaned_index_entry(&self, object_id: u64, operation: &'static str) {
        let _mutation = self.lock_payload_mutations(&[object_id]);
        if !self.payload_missing(object_id, operation) {
            return;
        }
        warn!(
            object_id,
            operation,
            "local payload runtime detected index entry without payload; pruning stale index entry"
        );
        if let Err(error) = self.index.remove(object_id) {
            warn!(
                object_id,
                operation,
                error = ?error,
                "local payload runtime failed to prune stale index entry"
            );
        }
        self.refresh_runtime_pin_bytes(&[object_id]);
    }

    fn payload_missing(&self, object_id: u64, operation: &'static str) -> bool {
        match self.payload_store.payload_exists(object_id) {
            Ok(exists) => !exists,
            Err(error) => {
                warn!(
                    object_id,
                    operation,
                    error = ?error,
                    "local payload runtime payload existence probe failed"
                );
                false
            }
        }
    }

    fn begin_dirty_validation(&self) -> Option<DirtyValidationGuard<'_>> {
        if self
            .dirty_validation_in_progress
            .swap(true, Ordering::AcqRel)
        {
            return None;
        }
        let now = Instant::now();
        let mut last_prune = self.last_dirty_orphan_prune_at.lock();
        if now.duration_since(*last_prune) < DIRTY_ORPHAN_PRUNE_MIN_INTERVAL {
            self.dirty_validation_in_progress
                .store(false, Ordering::Release);
            return None;
        }
        *last_prune = now;
        Some(DirtyValidationGuard { backend: self })
    }

    fn remove_orphaned_index_entries(&self, object_ids: &[u64], operation: &'static str) {
        if object_ids.is_empty() {
            return;
        }
        let _mutations = self.lock_payload_mutations(object_ids);
        let still_orphaned = object_ids
            .iter()
            .copied()
            .filter(|object_id| self.payload_missing(*object_id, operation))
            .collect::<Vec<_>>();
        if still_orphaned.is_empty() {
            return;
        }
        warn!(
            operation,
            orphan_count = still_orphaned.len(),
            "local payload runtime pruning stale index entries that no longer have payload files"
        );
        if let Err(error) = self.index.remove_batch(&still_orphaned) {
            warn!(
                operation,
                orphan_count = still_orphaned.len(),
                error = ?error,
                "local payload runtime batch prune of stale index entries failed"
            );
        } else {
            self.forget_access_touches(&still_orphaned);
        }
        self.refresh_runtime_pin_bytes(&still_orphaned);
    }

    fn remove_payload_chunk(&self, object_ids: &[u64]) -> Result<(), LocalPayloadBackendError> {
        let _mutations = self.lock_payload_mutations(object_ids);
        self.remove_payload_chunk_locked(object_ids)
    }

    fn remove_payload_chunk_locked(
        &self,
        object_ids: &[u64],
    ) -> Result<(), LocalPayloadBackendError> {
        if self.index.any_present(object_ids)? {
            return self.remove_payloads_locked(object_ids);
        }
        for &object_id in object_ids {
            if self.payload_store.payload_path_exists(object_id)? {
                return self.remove_payloads_locked(object_ids);
            }
        }
        // No persistent ownership remains, but stale runtime state must still be cleared.
        self.forget_runtime_pins(object_ids);
        self.forget_access_touches(object_ids);
        self.payload_store.invalidate_runtime_state(object_ids);
        self.note_storage_state_change();
        Ok(())
    }

    fn remove_payloads_locked(&self, object_ids: &[u64]) -> Result<(), LocalPayloadBackendError> {
        let intent = self.payload_store.prepare_removal(object_ids)?;
        if let Err(error) = self.index.remove_batch(object_ids) {
            // A redb commit error may have applied the deletion. Keep recovery ownership.
            return Err(error.into());
        }
        self.forget_runtime_pins(object_ids);
        self.forget_access_touches(object_ids);
        let result = self.payload_store.rollback_batch(object_ids, intent);
        self.note_storage_state_change();
        result.map_err(LocalPayloadBackendError::from)
    }

    // The caller holds the object's mutation stripe through removal.
    fn can_evict_locked(&self, entry: &CacheIndexEntry) -> bool {
        entry.evictable
            && entry.origin != LocalPayloadOrigin::Scratch
            && entry.lifecycle == LocalPayloadLifecycleState::Uploaded
            && entry.upload_state == LocalPayloadUploadState::None
            && !self.is_runtime_pinned(entry.object_id)
    }

    fn evict_batch_internal(
        &self,
        object_ids: &[u64],
        downloaded_only: bool,
    ) -> Result<u64, LocalPayloadBackendError> {
        #[cfg(test)]
        if let Some(hook) = self.before_eviction.lock().take() {
            hook(self);
        }
        let _mutations = self.lock_payload_mutations(object_ids);
        let mut eligible = Vec::with_capacity(object_ids.len());
        let mut removed_bytes = 0_u64;
        for &object_id in object_ids {
            let Some(entry) = self.index.get_entry(object_id)?.filter(|entry| {
                self.can_evict_locked(entry)
                    && (!downloaded_only || entry.origin == LocalPayloadOrigin::Downloaded)
            }) else {
                self.eviction_scan_skipped_non_evictable
                    .fetch_add(1, Ordering::Relaxed);
                continue;
            };
            removed_bytes = removed_bytes.saturating_add(entry.payload_len);
            eligible.push(object_id);
        }
        if eligible.is_empty() {
            return Ok(0);
        }
        self.remove_payloads_locked(&eligible)?;
        Ok(removed_bytes)
    }

    fn note_storage_state_change(&self) {
        let mut epoch = self.storage_state_epoch.lock();
        *epoch = (*epoch).wrapping_add(1);
        self.storage_state_changed.notify_all();
    }

    fn low_space_upload_drain_wait(&self) -> Duration {
        #[cfg(test)]
        {
            *self.low_space_wait_timeout.lock()
        }
        #[cfg(not(test))]
        {
            LOW_SPACE_UPLOAD_DRAIN_WAIT
        }
    }

    fn wait_for_storage_state_change(&self, observed_epoch: u64, wait_timeout: Duration) -> bool {
        let mut epoch = self.storage_state_epoch.lock();
        if *epoch != observed_epoch {
            return true;
        }
        #[cfg(test)]
        if let Some(wait_started) = self.low_space_wait_started.lock().take() {
            wait_started.wait();
        }
        #[cfg(test)]
        if let Some(probe) = self.low_space_wait_probe.lock().as_ref() {
            let _ = probe.send(());
        }
        let deadline = Instant::now() + wait_timeout;
        while *epoch == observed_epoch {
            if self
                .storage_state_changed
                .wait_until(&mut epoch, deadline)
                .timed_out()
            {
                break;
            }
        }
        *epoch != observed_epoch
    }

    fn retry_non_evictable_put_after_upload_drain(
        &self,
        target_bytes: u64,
        payload_len: u64,
        mut current_after_evict: u64,
    ) -> Result<u64, LocalPayloadBackendError> {
        let mut progress_waits = 0;
        let mut no_progress_waits = 0;
        loop {
            if !self
                .budget_governor
                .exceeds_budget_after_insert(current_after_evict, payload_len)
            {
                break;
            }

            let observed_epoch = *self.storage_state_epoch.lock();
            let dirty_object_count = self.index.dirty_object_count()?;
            if dirty_object_count == 0 {
                current_after_evict =
                    self.evict_to_target_bytes(target_bytes, "put_low_space_retry")?;
                break;
            }

            let wait_timeout = self.low_space_upload_drain_wait();
            debug!(
                progress_waits,
                current_bytes = current_after_evict,
                target_bytes,
                payload_len,
                dirty_object_count,
                progress_wait_limit = LOW_SPACE_UPLOAD_DRAIN_PROGRESS_RETRIES,
                wait_ms = wait_timeout.as_millis(),
                "local payload runtime low-space put waiting for pending upload drain progress"
            );
            if !self.wait_for_storage_state_change(observed_epoch, wait_timeout) {
                current_after_evict =
                    self.evict_to_target_bytes(target_bytes, "put_low_space_retry")?;
                if !self
                    .budget_governor
                    .exceeds_budget_after_insert(current_after_evict, payload_len)
                {
                    break;
                }
                no_progress_waits += 1;
                if no_progress_waits < LOW_SPACE_UPLOAD_DRAIN_PROGRESS_RETRIES {
                    continue;
                }
                let exhausted_total = self
                    .low_space_exhausted_waits
                    .fetch_add(1, Ordering::Relaxed)
                    .wrapping_add(1);
                debug!(
                    current_bytes = current_after_evict,
                    target_bytes,
                    payload_len,
                    dirty_object_count,
                    exhausted_total,
                    "local payload runtime low-space put retry exhausted without upload drain progress"
                );
                break;
            }

            no_progress_waits = 0;
            progress_waits += 1;
            let progress_total = self
                .low_space_progress_waits
                .fetch_add(1, Ordering::Relaxed)
                .wrapping_add(1);
            let before_retry_evict_bytes = current_after_evict;
            current_after_evict =
                self.evict_to_target_bytes(target_bytes, "put_low_space_retry")?;
            debug!(
                progress_waits,
                progress_wait_limit = LOW_SPACE_UPLOAD_DRAIN_PROGRESS_RETRIES,
                progress_total,
                current_bytes = current_after_evict,
                freed_bytes = before_retry_evict_bytes.saturating_sub(current_after_evict),
                target_bytes,
                payload_len,
                "local payload runtime low-space put observed upload drain progress"
            );
            if progress_waits >= LOW_SPACE_UPLOAD_DRAIN_PROGRESS_RETRIES
                && self
                    .budget_governor
                    .exceeds_budget_after_insert(current_after_evict, payload_len)
            {
                let exhausted_total = self
                    .low_space_exhausted_waits
                    .fetch_add(1, Ordering::Relaxed)
                    .wrapping_add(1);
                debug!(
                    current_bytes = current_after_evict,
                    target_bytes,
                    payload_len,
                    progress_waits,
                    exhausted_total,
                    "local payload runtime low-space put retry exhausted after bounded upload drain progress waits"
                );
                break;
            }
        }
        Ok(current_after_evict)
    }

    #[cfg(test)]
    pub(crate) fn eviction_scan_visited_rows(&self) -> u64 {
        self.eviction_scan_visited_rows.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    fn low_space_progress_wait_count(&self) -> u64 {
        self.low_space_progress_waits.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    fn low_space_exhausted_wait_count(&self) -> u64 {
        self.low_space_exhausted_waits.load(Ordering::Relaxed)
    }

    fn flush_access_touches(&self, force: bool, operation: &'static str) {
        let pending_ids = {
            let mut pending = self.access_touch.shared.pending.lock();
            let Some(pending_ids) = pending.take_ready_for_flush(force, Instant::now()) else {
                return;
            };
            pending_ids
        };
        self.access_touch.shared.flush_ids(pending_ids, operation);
    }

    fn forget_access_touches(&self, object_ids: &[u64]) {
        if object_ids.is_empty() {
            return;
        }
        let mut pending = self.access_touch.shared.pending.lock();
        pending.forget_many(object_ids);
    }

    fn evict_to_target_bytes_impl(
        &self,
        target_bytes: u64,
        operation: &'static str,
    ) -> Result<u64, LocalPayloadBackendError> {
        self.flush_access_touches(true, operation);
        let stats = self.index.stats()?;
        if stats.budgeted_bytes() <= target_bytes {
            return Ok(stats.budgeted_bytes());
        }

        let mut cursor = None;
        // The deletion limit also caps Durable shard-directory barriers per batch.
        let mut batch = Vec::with_capacity(EVICTION_DELETE_BATCH_SIZE);
        let mut current = stats.budgeted_bytes();
        let mut planned = 0_u64;
        let reclaim = |batch: &mut Vec<u64>,
                       planned: &mut u64,
                       current: u64|
         -> Result<u64, LocalPayloadBackendError> {
            let removed = self.evict_batch_internal(batch, false)?;
            batch.clear();
            let remaining = current.saturating_sub(removed);
            if removed != std::mem::take(planned) || remaining <= target_bytes {
                // A concurrent rewrite or removal can also change the starting total.
                return Ok(self.index.stats()?.budgeted_bytes());
            }
            Ok(remaining)
        };
        // Bound this pass even when writers keep appending or touching candidates.
        let Some(last) = self.index.last_eviction_order()? else {
            return Ok(self.index.stats()?.budgeted_bytes());
        };
        loop {
            if current <= target_bytes {
                break;
            }

            let page = self
                .index
                .eviction_candidates_page_stats(cursor, EVICTION_CANDIDATE_PAGE_SIZE)?;
            self.eviction_scan_visited_rows
                .fetch_add(page.scanned_rows, Ordering::Relaxed);
            cursor = page.next_cursor;
            let mut skipped_non_evictable = page.skipped_non_evictable;
            for candidate in page.entries {
                if current <= target_bytes || candidate.access_order > last {
                    break;
                }
                if self.is_runtime_pinned(candidate.object_id) {
                    skipped_non_evictable = skipped_non_evictable.saturating_add(1);
                    continue;
                }
                batch.push(candidate.object_id);
                planned = planned.saturating_add(candidate.payload_len);
                if batch.len() >= EVICTION_DELETE_BATCH_SIZE || planned >= current - target_bytes {
                    current = reclaim(&mut batch, &mut planned, current)?;
                }
            }
            if skipped_non_evictable > 0 {
                let skipped_total = self
                    .eviction_scan_skipped_non_evictable
                    .fetch_add(skipped_non_evictable, Ordering::Relaxed)
                    .saturating_add(skipped_non_evictable);
                debug!(
                    operation,
                    scanned_rows = page.scanned_rows,
                    skipped_non_evictable,
                    skipped_non_evictable_total = skipped_total,
                    "local payload runtime eviction candidate scan skipped non-evictable rows"
                );
            }
            if !batch.is_empty() {
                current = reclaim(&mut batch, &mut planned, current)?;
            }
            if cursor.is_none_or(|order| order >= last) {
                break;
            }
        }

        let final_current = self.index.stats()?.budgeted_bytes();
        if final_current > target_bytes {
            warn!(
                operation,
                current_bytes = final_current,
                target_bytes,
                "local payload runtime budget pressure remained above target after deterministic eviction pass"
            );
        }
        Ok(final_current)
    }

    fn evict_to_target_bytes(
        &self,
        target_bytes: u64,
        operation: &'static str,
    ) -> Result<u64, LocalPayloadBackendError> {
        let _eviction_guard = self.eviction_pass_lock.lock();
        self.evict_to_target_bytes_impl(target_bytes, operation)
    }

    fn try_evict_to_target_bytes(
        &self,
        target_bytes: u64,
        operation: &'static str,
    ) -> Result<Option<u64>, LocalPayloadBackendError> {
        let Some(_eviction_guard) = self.eviction_pass_lock.try_lock() else {
            return Ok(None);
        };
        self.evict_to_target_bytes_impl(target_bytes, operation)
            .map(Some)
    }

    fn put_reservation(&self) -> PutReservation<'_> {
        PutReservation {
            runtime: self,
            bytes: 0,
            committed: None,
        }
    }

    fn diagnostic_stats(&self, entry: CacheIndexEntry) -> LocalPayloadObjectStats {
        LocalPayloadObjectStats {
            payload_len: entry.payload_len,
            lifecycle: entry.lifecycle,
            origin: entry.origin,
            upload_state: entry.upload_state,
            last_access_unix_millis: entry.last_access_unix_millis,
            evictable: entry.evictable && !self.is_runtime_pinned(entry.object_id),
        }
    }

    fn is_runtime_pinned(&self, object_id: u64) -> bool {
        self.runtime_pinned.lock().contains(object_id)
    }

    /// Re-reads the index rows of pinned `object_ids` and updates the bytes their pins hide.
    ///
    /// Callers hold the payload mutation gates for `object_ids`, so no row can change
    /// between the read and the update.
    fn refresh_runtime_pin_bytes(&self, object_ids: &[u64]) {
        let pinned = {
            let runtime_pinned = self.runtime_pinned.lock();
            object_ids
                .iter()
                .copied()
                .filter(|object_id| runtime_pinned.contains(*object_id))
                .collect::<Vec<_>>()
        };
        if pinned.is_empty() {
            return;
        }
        // Read outside runtime_pinned so other pins are not blocked on redb.
        let entries = self.index.get_entries(&pinned).unwrap_or_else(|error| {
            warn!(
                object_count = pinned.len(),
                error = ?error,
                "local payload runtime pinned evictable lookup failed"
            );
            vec![None; pinned.len()]
        });
        let mut runtime_pinned = self.runtime_pinned.lock();
        for (object_id, entry) in pinned.into_iter().zip(entries) {
            let bytes = entry
                .filter(|entry| {
                    entry.lifecycle == LocalPayloadLifecycleState::Uploaded && entry.evictable
                })
                .map_or(0, |entry| entry.payload_len);
            runtime_pinned.set_evictable_bytes(object_id, bytes);
        }
    }

    fn forget_runtime_pins(&self, object_ids: &[u64]) {
        if object_ids.is_empty() {
            return;
        }
        let mut runtime_pinned = self.runtime_pinned.lock();
        for object_id in object_ids {
            runtime_pinned.forget(*object_id);
        }
    }
}

impl From<file_payload_store::FilePayloadStoreError> for LocalPayloadBackendError {
    fn from(error: file_payload_store::FilePayloadStoreError) -> Self {
        match error {
            file_payload_store::FilePayloadStoreError::Io(error) => Self::Io(error),
            other => Self::Other(Box::new(other)),
        }
    }
}

impl From<CacheIndexError> for LocalPayloadBackendError {
    fn from(error: CacheIndexError) -> Self {
        Self::Other(Box::new(error))
    }
}

impl LocalPayloadBackendRuntime {
    /// Index used for bounded scrub scans and durable checkpoints.
    pub fn scrub_index(&self) -> &CacheIndex {
        &self.index
    }

    /// Inspect a verified clean payload without touching access order.
    pub fn check_scrub_entry(
        &self,
        entry: &CacheIndexEntry,
    ) -> Result<ScrubCheck, LocalPayloadBackendError> {
        let Some(checksum) = entry.xxh64 else {
            return Ok(ScrubCheck::Skipped);
        };
        let file = {
            // Pin the observed file identity under the stripe. Rewrites install
            // a replacement file, so the hash can run after releasing the stripe.
            let _mutation = self.lock_payload_mutations(&[entry.object_id]);
            let Some(current) = self.index.get_entry(entry.object_id)? else {
                return Ok(ScrubCheck::Skipped);
            };
            if current.lifecycle != LocalPayloadLifecycleState::Uploaded
                || current.upload_state != LocalPayloadUploadState::None
                || ObservedPayload::from(&current) != ObservedPayload::from(entry)
            {
                return Ok(ScrubCheck::Skipped);
            }
            std::fs::File::open(self.layout.payload_object_path(entry.object_id))
        };
        Ok(
            match check_scrub_payload(file, entry.payload_len, checksum) {
                Ok(None) => ScrubCheck::Clean,
                Ok(Some(kind)) => kind,
                Err(error) if error.kind() == io::ErrorKind::NotFound => ScrubCheck::Missing,
                Err(_) => ScrubCheck::Io,
            },
        )
    }

    /// Admit repaired bytes only if another writer has not populated the cache.
    pub fn put_scrub_refetch(
        &self,
        object_id: u64,
        data: &[u8],
        xxh64: Option<u64>,
    ) -> Result<(), LocalPayloadBackendError> {
        self.put_payload(object_id, data, true, xxh64, true)
    }

    // A read fill is optional. Recheck after budget admission under the same
    // mutation gate as writer puts, upload transitions and runtime pins.
    fn download_would_replace_protected_payload(
        &self,
        object_id: u64,
    ) -> Result<bool, LocalPayloadBackendError> {
        Ok(self
            .index
            .get_entry(object_id)?
            .is_some_and(|entry| !self.can_evict_locked(&entry)))
    }

    fn put_payload(
        &self,
        object_id: u64,
        data: &[u8],
        evictable: bool,
        xxh64: Option<u64>,
        only_if_absent: bool,
    ) -> Result<(), LocalPayloadBackendError> {
        let payload_len = u64::try_from(data.len()).map_err(|_| {
            LocalPayloadBackendError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "payload length exceeds u64",
            ))
        })?;
        if only_if_absent && self.index.get_entry(object_id)?.is_some() {
            return Ok(());
        }
        let mut reservation = self.put_reservation();
        if !reservation.admit(payload_len, evictable.then_some(object_id))? {
            return Ok(());
        }

        let _mutation = self.lock_payload_mutations(&[object_id]);

        if only_if_absent {
            // Absence under the mutation stripe also proves there is no stale checksum.
            if self.index.get_entry(object_id)?.is_some() {
                return Ok(());
            }
        } else {
            if evictable && self.download_would_replace_protected_payload(object_id)? {
                return Ok(());
            }
            // The file may be replaced before the new index row commits.
            self.index.clear_checksums_before_put(&[object_id])?;
        }
        let payload_commit = self
            .payload_store
            .put_with_intent(object_id, data)
            .map_err(|error| self.note_payload_write_error(error))?;

        // Leave the real file/index crash boundary intact for startup recovery tests.
        #[cfg(test)]
        if self
            .stop_next_put_before_index
            .swap(false, Ordering::Relaxed)
        {
            return Err(LocalPayloadBackendError::Io(io::Error::new(
                io::ErrorKind::Interrupted,
                "injected stop after payload commit and before index commit",
            )));
        }

        let lifecycle = if evictable {
            LocalPayloadLifecycleState::Uploaded
        } else {
            LocalPayloadLifecycleState::Dirty
        };
        let payload_key = self
            .layout
            .payload_object_relative_path(object_id)
            .to_string_lossy()
            .into_owned()
            .into_bytes();
        if let Err(error) = self.index.upsert_with_xxh64(
            CacheIndexUpsert {
                object_id,
                payload_key,
                payload_len,
                lifecycle,
                origin: if evictable {
                    LocalPayloadOrigin::Downloaded
                } else {
                    LocalPayloadOrigin::Local
                },
                upload_state: if evictable {
                    LocalPayloadUploadState::None
                } else {
                    LocalPayloadUploadState::Pending
                },
                evictable,
            },
            xxh64,
        ) {
            if let Err(rollback_error) =
                self.rollback_failed_index_put(&[object_id], payload_commit)
            {
                warn!(object_id, error = ?rollback_error,
                    "local payload runtime rollback failed; retained recovery intent");
            }
            warn!(
                object_id,
                volume_uuid = ?self.volume_uuid,
                error = ?error,
                "local payload runtime index upsert failed after payload write; attempted payload rollback"
            );
            // A failed commit may still have applied, so refresh from the index either way.
            self.refresh_runtime_pin_bytes(&[object_id]);
            return Err(error.into());
        }

        self.refresh_runtime_pin_bytes(&[object_id]);
        payload_commit.complete();
        Ok(())
    }

    fn finish_upload(
        &self,
        object_id: u64,
        verified: Option<(u64, u64, u64)>,
    ) -> Result<(), LocalPayloadBackendError> {
        let _mutation = self.lock_payload_mutations(&[object_id]);
        let result = self.index.mark_uploaded_with_xxh64(object_id, verified);
        self.refresh_runtime_pin_bytes(&[object_id]);
        result?;
        self.note_storage_state_change();
        Ok(())
    }
}

/// Result of inspecting an observed local payload for a scrub pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScrubCheck {
    /// The entry was ineligible for verification or changed since it was scanned.
    Skipped,
    /// The payload length and checksum match the index.
    Clean,
    /// The payload length matches, but its checksum differs from the index.
    Checksum,
    /// The payload file was absent.
    Missing,
    /// The payload length differs from the indexed length.
    Size,
    /// A filesystem operation failed while opening or inspecting the payload.
    Io,
}

fn check_scrub_payload(
    file: io::Result<std::fs::File>,
    payload_len: u64,
    expected_checksum: u64,
) -> io::Result<Option<ScrubCheck>> {
    let file = file?;
    if file.metadata()?.len() != payload_len {
        return Ok(Some(ScrubCheck::Size));
    }
    let mut hasher = Xxh64::new(0);
    let len = io::copy(&mut file.take(payload_len.saturating_add(1)), &mut hasher)?;
    Ok(if len != payload_len {
        Some(ScrubCheck::Size)
    } else if hasher.digest() != expected_checksum {
        Some(ScrubCheck::Checksum)
    } else {
        None
    })
}

impl LocalPayloadBackendRuntime {
    // Only an indexed object with a primary file can be reused without a write.
    fn existing_stage_objects(
        &self,
        ids: &[u64],
    ) -> Result<HashSet<u64>, LocalPayloadBackendError> {
        let mut existing = HashSet::new();
        for entry in self.index.get_entries(ids)?.into_iter().flatten() {
            if self.payload_store.payload_path_exists(entry.object_id)? {
                existing.insert(entry.object_id);
            }
        }
        Ok(existing)
    }

    fn put_batch_with_mode(
        &self,
        entries: &[LocalPayloadPut],
        mode: BatchPutMode,
    ) -> Result<Vec<u64>, LocalPayloadBackendError> {
        let scratch = mode == BatchPutMode::Scratch;
        if entries.is_empty() {
            return Ok(Vec::new());
        }

        // Reserve the entire writer set before any optional downloads, while
        // preserving the original order for file and index publication.
        let mut reservation = self.put_reservation();
        let mut unreserved = HashSet::new();
        if !scratch && self.budget_governor.budget_bytes().is_some() {
            if mode == BatchPutMode::Stage {
                // Reused writer outputs are already in the committed byte count.
                let ids: Vec<_> = entries
                    .iter()
                    .filter(|entry| !entry.evictable)
                    .map(|entry| entry.object_id)
                    .collect();
                unreserved = self.existing_stage_objects(&ids)?;
            }
            let writer_bytes = entries
                .iter()
                .filter(|entry| !entry.evictable && !unreserved.contains(&entry.object_id))
                .fold(0_u64, |total, entry| {
                    total.saturating_add(entry.data.len() as u64)
                });
            if writer_bytes != 0 {
                reservation.admit(writer_bytes, None)?;
            }
        }

        let mut updates = Vec::with_capacity(entries.len());
        let mut persisted_entries = Vec::with_capacity(entries.len());

        for entry in entries {
            let payload_len = u64::try_from(entry.data.len()).map_err(|_| {
                LocalPayloadBackendError::Io(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "payload length exceeds u64",
                ))
            })?;

            if !scratch
                && entry.evictable
                && !reservation.admit(payload_len, Some(entry.object_id))?
            {
                continue;
            }

            let lifecycle = if scratch || entry.evictable {
                LocalPayloadLifecycleState::Uploaded
            } else {
                LocalPayloadLifecycleState::Dirty
            };
            // Reuse the generated relative path's buffer for the index key.
            let payload_key = self
                .layout
                .payload_object_relative_path(entry.object_id)
                .into_os_string()
                .into_string()
                .unwrap_or_else(|path| path.to_string_lossy().into_owned())
                .into_bytes();
            updates.push(CacheIndexUpsert {
                object_id: entry.object_id,
                payload_key,
                payload_len,
                lifecycle,
                origin: if scratch {
                    LocalPayloadOrigin::Scratch
                } else if entry.evictable {
                    LocalPayloadOrigin::Downloaded
                } else {
                    LocalPayloadOrigin::Local
                },
                upload_state: if scratch || entry.evictable {
                    LocalPayloadUploadState::None
                } else {
                    LocalPayloadUploadState::Pending
                },
                evictable: !scratch && entry.evictable,
            });
            persisted_entries.push(PayloadBatchEntry {
                object_id: entry.object_id,
                data: entry.data.as_ref(),
            });
        }

        if updates.is_empty() {
            return Ok(Vec::new());
        }

        let mut written_object_ids = persisted_entries
            .iter()
            .map(|entry| entry.object_id)
            .collect::<Vec<_>>();
        let (_mutations, mut protected) = loop {
            let mutations = self.lock_payload_mutations(&written_object_ids);
            if mode != BatchPutMode::Stage {
                break (mutations, HashSet::new());
            }
            let existing = self.existing_stage_objects(&written_object_ids)?;
            if unreserved.is_subset(&existing) {
                break (mutations, existing);
            }

            // Admission can reclaim a previously uploaded output. Reserve its
            // replacement outside the gates, then recheck ownership. Each pass
            // removes at least one ID from the original exemption set.
            drop(mutations);
            let extra = updates
                .iter()
                .filter(|entry| {
                    !entry.evictable
                        && unreserved.contains(&entry.object_id)
                        && !existing.contains(&entry.object_id)
                })
                .fold(0_u64, |total, entry| {
                    total.saturating_add(entry.payload_len)
                });
            unreserved.retain(|id| existing.contains(id));
            reservation.committed = None;
            reservation.admit(extra, None)?;
        };
        for update in &updates {
            if update.evictable
                && self.download_would_replace_protected_payload(update.object_id)?
            {
                protected.insert(update.object_id);
            }
        }
        if !protected.is_empty() {
            updates.retain(|entry| !protected.contains(&entry.object_id));
            persisted_entries.retain(|entry| !protected.contains(&entry.object_id));
            written_object_ids.retain(|id| !protected.contains(id));
            if updates.is_empty() {
                return Ok(Vec::new());
            }
        }
        self.index.clear_checksums_before_put(&written_object_ids)?;

        let batch_commit = self
            .payload_store
            .put_batch_with_durability(&persisted_entries, scratch)
            .map_err(|error| self.note_payload_write_error(error))?;

        if let Err(error) = self.index.upsert_many(&updates) {
            if let Err(rollback_error) =
                self.rollback_failed_index_put(&written_object_ids, batch_commit)
            {
                warn!(object_count = persisted_entries.len(), error = ?rollback_error,
                    "local payload runtime batch rollback failed; retained recovery intent");
            }
            warn!(
                object_count = persisted_entries.len(),
                error = ?error,
                "local payload runtime batch index upsert failed after payload writes; attempted payload rollback"
            );
            self.refresh_runtime_pin_bytes(&written_object_ids);
            return Err(error.into());
        }

        self.refresh_runtime_pin_bytes(&written_object_ids);
        batch_commit.complete();
        Ok(written_object_ids)
    }
}

impl LocalPayloadBackend for LocalPayloadBackendRuntime {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn evict_truncated_download(
        &self,
        object_id: u64,
        required_len: u64,
    ) -> Result<CorruptEvictionOutcome, LocalPayloadBackendError> {
        let _mutation = self.lock_payload_mutations(&[object_id]);
        let Some(entry) = self.index.get_entry(object_id)? else {
            return Ok(CorruptEvictionOutcome::Changed);
        };
        if entry.origin != LocalPayloadOrigin::Downloaded || !self.can_evict_locked(&entry) {
            return Ok(CorruptEvictionOutcome::NotEligible);
        }
        // Validate the current path, not the stale handle that reported EOF.
        // A replacement can have arrived between the read and the last unpin.
        match std::fs::metadata(self.layout.payload_object_path(object_id)) {
            Ok(meta) if !meta.is_file() => return Ok(CorruptEvictionOutcome::NotEligible),
            Ok(meta) if meta.len() >= required_len => {
                return Ok(CorruptEvictionOutcome::NotCorrupt);
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        self.remove_payloads_locked(&[object_id])?;
        Ok(CorruptEvictionOutcome::Evicted)
    }

    fn evict_corrupt(
        &self,
        object_id: u64,
        observed: &ObservedPayload,
    ) -> Result<CorruptEvictionOutcome, LocalPayloadBackendError> {
        let _mutation = self.lock_payload_mutations(&[object_id]);
        let Some(entry) = self.index.get_entry(object_id)? else {
            return Ok(CorruptEvictionOutcome::Changed);
        };
        if !self.can_evict_locked(&entry) {
            return Ok(CorruptEvictionOutcome::NotEligible);
        }
        if ObservedPayload::from(&entry) != *observed {
            return Ok(CorruptEvictionOutcome::Changed);
        }
        let Some(expected_checksum) = entry.xxh64 else {
            return Ok(CorruptEvictionOutcome::NotEligible);
        };

        match check_scrub_payload(
            std::fs::File::open(self.layout.payload_object_path(object_id)),
            entry.payload_len,
            expected_checksum,
        ) {
            Ok(None) => return Ok(CorruptEvictionOutcome::NotCorrupt),
            Ok(Some(_)) => {}
            Err(error) => {
                tracing::debug!(object_id, kind = ?error.kind(), "cache scrub confirmed unreadable payload")
            }
        }
        #[cfg(test)]
        if let Some((checked, resume)) = self.pause_after_corrupt_check.lock().take() {
            let _ = checked.send(());
            let _ = resume.recv_timeout(Duration::from_secs(5));
        }
        self.remove_payloads_locked(&[object_id])?;
        Ok(CorruptEvictionOutcome::Evicted)
    }

    fn get(&self, object_id: u64) -> Option<Bytes> {
        if !self.has_index_entry(object_id) {
            return None;
        }
        let payload = self.payload_store.get(object_id);
        if let Some(payload) = payload {
            self.touch_access_if_read(object_id, 1, "get");
            return Some(payload);
        }
        if self.payload_missing(object_id, "get") {
            self.remove_orphaned_index_entry(object_id, "get");
        }
        None
    }

    fn read_into(&self, object_id: u64, data_offset: usize, out: &mut [u8]) -> Option<usize> {
        if !self.has_index_entry(object_id) {
            return None;
        }
        let read = self.payload_store.read_into(object_id, data_offset, out);
        if let Some(bytes) = read {
            self.touch_access_if_read(object_id, bytes, "read_into");
            return Some(bytes);
        }
        if self.payload_missing(object_id, "read_into") {
            self.remove_orphaned_index_entry(object_id, "read_into");
        }
        None
    }

    fn get_for_upload(&self, object_id: u64) -> Option<Bytes> {
        match self.index.get_entry(object_id) {
            Ok(Some(_)) => {}
            Ok(None) => return None,
            Err(error) => {
                warn!(
                    object_id,
                    error = ?error,
                    "local payload runtime index get_for_upload lookup failed"
                );
                return None;
            }
        }
        let payload = self.payload_store.get(object_id);
        if payload.is_none() && self.payload_missing(object_id, "get_for_upload") {
            self.remove_orphaned_index_entry(object_id, "get_for_upload");
        }
        payload
    }

    fn contains(&self, object_id: u64) -> bool {
        self.has_index_entry(object_id) && self.payload_store.contains(object_id)
    }

    fn advise_will_need(&self, object_id: u64) {
        if !self.has_index_entry(object_id) {
            return;
        }
        self.payload_store.advise_will_need(object_id);
        self.touch_access_if_read(object_id, 1, "advise_will_need");
    }

    fn put(
        &self,
        object_id: u64,
        data: &[u8],
        evictable: bool,
    ) -> Result<(), LocalPayloadBackendError> {
        self.put_with_checksum(object_id, data, evictable, None)
    }

    fn put_with_checksum(
        &self,
        object_id: u64,
        data: &[u8],
        evictable: bool,
        xxh64: Option<u64>,
    ) -> Result<(), LocalPayloadBackendError> {
        self.put_payload(object_id, data, evictable, xxh64, false)
    }

    fn put_batch(&self, entries: &[LocalPayloadPut]) -> Result<(), LocalPayloadBackendError> {
        self.put_batch_with_mode(entries, BatchPutMode::Normal)
            .map(drop)
    }

    fn put_writer_batch(
        &self,
        entries: &[LocalPayloadPut],
    ) -> Result<Vec<u64>, LocalPayloadBackendError> {
        self.put_batch_with_mode(entries, BatchPutMode::Stage)
    }

    fn admit_scratch_write(&self) -> Result<(), LocalPayloadBackendError> {
        let status = self.physical_space_status();
        if let Some((available, reserve)) = status.available_bytes.zip(status.reserve_bytes)
            && available < reserve
        {
            return Err(io::Error::from(io::ErrorKind::StorageFull).into());
        }
        Ok(())
    }

    fn put_scratch_batch(
        &self,
        entries: &[LocalPayloadPut],
    ) -> Result<(), LocalPayloadBackendError> {
        self.put_batch_with_mode(entries, BatchPutMode::Scratch)
            .map(drop)
    }

    fn sync_data(&self) -> Result<(), LocalPayloadBackendError> {
        self.flush_access_touches(true, "sync_data");
        self.payload_store
            .sync_data()
            .map_err(LocalPayloadBackendError::from)
    }

    fn run_pressure_maintenance(&self) -> Result<(), LocalPayloadBackendError> {
        self.run_budget_pressure_maintenance()?;
        self.run_disk_pressure_maintenance(Instant::now(), platform::filesystem_space)
    }

    // Dirty/Uploading rows are never evictable, so these transitions leave pinned bytes unchanged.
    fn mark_uploading(&self, object_id: u64) -> Result<(), LocalPayloadBackendError> {
        self.mark_uploading_with_order(object_id).map(|_| ())
    }

    fn mark_uploading_with_order(
        &self,
        object_id: u64,
    ) -> Result<Option<u64>, LocalPayloadBackendError> {
        let _mutation = self.lock_payload_mutations(&[object_id]);
        self.index
            .mark_uploading_with_order(object_id)
            .map_err(LocalPayloadBackendError::from)
    }

    fn mark_upload_failed(&self, object_id: u64) -> Result<(), LocalPayloadBackendError> {
        let _mutation = self.lock_payload_mutations(&[object_id]);
        self.index
            .mark_upload_failed(object_id)
            .map_err(LocalPayloadBackendError::from)
    }

    fn mark_uploaded(&self, object_id: u64) -> Result<(), LocalPayloadBackendError> {
        self.finish_upload(object_id, None)
    }

    fn mark_uploaded_with_checksum(
        &self,
        object_id: u64,
        dirty_order: u64,
        payload_len: u64,
        xxh64: u64,
    ) -> Result<(), LocalPayloadBackendError> {
        self.finish_upload(object_id, Some((dirty_order, payload_len, xxh64)))
    }

    fn pin(&self, object_id: u64) {
        let _mutation = self.lock_payload_mutations(&[object_id]);
        if self.runtime_pinned.lock().pin(object_id) {
            self.refresh_runtime_pin_bytes(&[object_id]);
        }
    }

    fn unpin(&self, object_id: u64) {
        let _mutation = self.lock_payload_mutations(&[object_id]);
        self.runtime_pinned.lock().unpin(object_id);
    }

    fn pin_batch(&self, object_ids: &[u64]) {
        if object_ids.is_empty() {
            return;
        }
        let _mutations = self.lock_payload_mutations(object_ids);
        let first_pins = {
            let mut runtime_pinned = self.runtime_pinned.lock();
            object_ids
                .iter()
                .copied()
                .filter(|object_id| runtime_pinned.pin(*object_id))
                .collect::<Vec<_>>()
        };
        self.refresh_runtime_pin_bytes(&first_pins);
    }

    fn unpin_batch(&self, object_ids: &[u64]) {
        if object_ids.is_empty() {
            return;
        }
        let _mutations = self.lock_payload_mutations(object_ids);
        let mut runtime_pinned = self.runtime_pinned.lock();
        for object_id in object_ids {
            runtime_pinned.unpin(*object_id);
        }
    }

    fn remove(&self, object_id: u64) -> Result<(), LocalPayloadBackendError> {
        self.remove_batch(&[object_id])
    }

    fn cleanup_unpinned(
        &self,
        object_ids: &[u64],
        mode: PayloadCleanup,
        cleanup: &mut dyn FnMut(u64) -> io::Result<bool>,
    ) -> Result<Vec<u64>, LocalPayloadBackendError> {
        let mut removed = Vec::new();
        for chunk in object_ids.chunks(PAYLOAD_REMOVAL_CHUNK_OBJECTS) {
            let _mutations = self.lock_payload_mutations(chunk);
            let start = removed.len();
            for &id in chunk {
                if self.is_runtime_pinned(id) {
                    continue;
                }
                if mode == PayloadCleanup::Evict
                    && !self
                        .index
                        .get_entry(id)?
                        .is_some_and(|entry| self.can_evict_locked(&entry))
                {
                    continue;
                }
                if cleanup(id)? {
                    removed.push(id);
                }
            }
            if removed.len() > start {
                self.remove_payload_chunk_locked(&removed[start..])?;
            }
        }
        Ok(removed)
    }

    fn remove_batch(&self, object_ids: &[u64]) -> Result<(), LocalPayloadBackendError> {
        // Removing a multi-gigabyte file covers every mutation stripe. Release
        // them between bounded chunks so concurrent materialization of new
        // payloads is not stalled for the whole removal.
        for chunk in object_ids.chunks(PAYLOAD_REMOVAL_CHUNK_OBJECTS) {
            self.remove_payload_chunk(chunk)?;
            #[cfg(test)]
            if let Some((removed, resume)) = self.pause_after_removal_chunk.lock().take() {
                let _ = removed.send(());
                let _ = resume.recv_timeout(Duration::from_secs(5));
            }
        }
        Ok(())
    }

    fn dirty_object_ids(&self) -> Vec<u64> {
        match self.index.dirty_uploading_entries() {
            Ok(entries) => {
                let _validation_guard = match self.begin_dirty_validation() {
                    Some(guard) => guard,
                    None => return entries.into_iter().map(|entry| entry.object_id).collect(),
                };
                if entries.is_empty() {
                    return entries.into_iter().map(|entry| entry.object_id).collect();
                }
                let mut object_ids = Vec::with_capacity(entries.len());
                let mut orphaned_ids = Vec::new();
                for entry in entries {
                    if self.payload_missing(entry.object_id, "dirty_object_ids") {
                        orphaned_ids.push(entry.object_id);
                    } else {
                        object_ids.push(entry.object_id);
                    }
                }
                self.remove_orphaned_index_entries(&orphaned_ids, "dirty_object_ids");
                object_ids
            }
            Err(error) => {
                warn!(
                    error = ?error,
                    "local payload runtime index dirty snapshot failed"
                );
                Vec::new()
            }
        }
    }

    fn dirty_object_count(&self) -> usize {
        match self.index.dirty_object_count() {
            Ok(count) => count,
            Err(error) => {
                warn!(error = ?error, "local payload runtime index dirty count lookup failed");
                0
            }
        }
    }

    fn try_dirty_object_count(&self) -> Option<usize> {
        self.index
            .dirty_object_count()
            .inspect_err(|error| {
                warn!(error = ?error, "local payload runtime index dirty count lookup failed");
            })
            .ok()
    }

    fn lifecycle_state(&self, object_id: u64) -> LocalPayloadLifecycleState {
        match self.index.get_entry(object_id) {
            Ok(Some(entry)) => {
                if self.payload_missing(object_id, "lifecycle_state") {
                    self.remove_orphaned_index_entry(object_id, "lifecycle_state");
                    LocalPayloadLifecycleState::Missing
                } else {
                    entry.lifecycle
                }
            }
            Ok(None) => LocalPayloadLifecycleState::Missing,
            Err(error) => {
                warn!(
                    object_id,
                    error = ?error,
                    "local payload runtime index lifecycle lookup failed"
                );
                LocalPayloadLifecycleState::Missing
            }
        }
    }

    fn is_evictable(&self, object_id: u64) -> bool {
        match self.index.get_entry(object_id) {
            Ok(Some(entry)) => {
                if self.payload_missing(object_id, "is_evictable") {
                    self.remove_orphaned_index_entry(object_id, "is_evictable");
                    false
                } else {
                    entry.evictable && !self.is_runtime_pinned(object_id)
                }
            }
            Ok(None) => false,
            Err(error) => {
                warn!(
                    object_id,
                    error = ?error,
                    "local payload runtime index evictable lookup failed"
                );
                false
            }
        }
    }

    fn try_storage_stats(&self) -> Option<LocalPayloadStorageStats> {
        match self.index.stats() {
            Ok(stats) => {
                let runtime_pinned_evictable_bytes = self.runtime_pinned.lock().evictable_bytes;
                Some(LocalPayloadStorageStats {
                    current_bytes: stats.current_bytes,
                    dirty_bytes: stats.dirty_bytes,
                    evictable_bytes: stats
                        .evictable_bytes
                        .saturating_sub(runtime_pinned_evictable_bytes),
                })
            }
            Err(error) => {
                warn!(error = ?error, "local payload runtime index storage stats lookup failed");
                None
            }
        }
    }

    fn object_stats(&self, object_id: u64) -> Option<LocalPayloadObjectStats> {
        match self.try_object_stats(object_id) {
            Ok(stats) => stats,
            Err(error) => {
                warn!(
                    object_id,
                    error = ?error,
                    "local payload runtime index object stats lookup failed"
                );
                None
            }
        }
    }

    fn try_object_stats(
        &self,
        object_id: u64,
    ) -> Result<Option<LocalPayloadObjectStats>, LocalPayloadBackendError> {
        Ok(self
            .index
            .get_entry(object_id)?
            .map(|entry| self.diagnostic_stats(entry)))
    }

    fn object_stats_batch(&self, ids: &[u64]) -> Vec<Option<LocalPayloadObjectStats>> {
        match self.index.get_entries(ids) {
            Ok(entries) => entries
                .into_iter()
                .map(|entry| entry.map(|row| self.diagnostic_stats(row)))
                .collect(),
            // Preserve individual misses and warnings when a batch cannot be read.
            Err(_) => ids.iter().map(|&id| self.object_stats(id)).collect(),
        }
    }

    fn visit_object_stats(
        &self,
        visit: &mut dyn FnMut(u64, LocalPayloadObjectStats),
    ) -> Result<(), LocalPayloadBackendError> {
        let mut after = None;
        loop {
            let page = self.index.scrub_page(after, 256)?;
            let Some(last) = page.last() else {
                return Ok(());
            };
            after = Some(last.object_id);
            for entry in page {
                visit(entry.object_id, self.diagnostic_stats(entry));
            }
        }
    }

    fn object_ids(&self) -> Vec<u64> {
        match self.index.all_object_ids() {
            Ok(object_ids) => object_ids,
            Err(error) => {
                warn!(error = ?error, "local payload runtime index object id snapshot failed");
                Vec::new()
            }
        }
    }
}

#[derive(Debug)]
struct PendingAccessTouches {
    object_ids: Vec<u64>,
    object_set: HashSet<u64>,
    last_flush_at: Instant,
    failed_flushes: u8,
    next_retry_at: Option<Instant>,
    /// A foreground enqueue already asked the flusher thread to run.
    flush_requested: bool,
}

/// State shared between the backend and its access-touch flusher thread.
#[derive(Debug)]
struct AccessTouchShared {
    index: Arc<CacheIndex>,
    pending: Mutex<PendingAccessTouches>,
    wake: Condvar,
    stop: AtomicBool,
    /// False when the flusher thread could not be spawned; reads then flush inline.
    flusher_running: AtomicBool,
}

impl AccessTouchShared {
    fn flush_ids(&self, pending_ids: Vec<u64>, operation: &'static str) {
        if let Err(error) = self
            .index
            .touch_access_many_unique(&pending_ids, ACCESS_TOUCH_MIN_INTERVAL)
        {
            warn!(
                operation,
                count = pending_ids.len(),
                error = ?error,
                "local payload runtime batched access touch failed"
            );
            self.pending.lock().requeue_after_failure(pending_ids);
        } else {
            self.pending.lock().record_flush_success();
        }
    }

    /// Flusher thread body: commits due access-touch batches off the read path.
    fn run_flusher(&self) {
        loop {
            let pending_ids = {
                let mut pending = self.pending.lock();
                if !self.stop.load(Ordering::Acquire) && !pending.flush_requested {
                    self.wake.wait_for(&mut pending, ACCESS_TOUCH_FLUSHER_TICK);
                }
                if self.stop.load(Ordering::Acquire) {
                    return;
                }
                pending.take_ready_for_flush(false, Instant::now())
            };
            if let Some(pending_ids) = pending_ids {
                self.flush_ids(pending_ids, "background");
            }
        }
    }
}

/// Owns the access-touch flusher thread; joined when the backend is dropped so
/// the redb index is not retained past the backend lifecycle.
#[derive(Debug)]
struct AccessTouchFlusher {
    shared: Arc<AccessTouchShared>,
    handle: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl AccessTouchFlusher {
    fn start(index: Arc<CacheIndex>) -> Self {
        let shared = Arc::new(AccessTouchShared {
            index,
            pending: Mutex::new(PendingAccessTouches::new()),
            wake: Condvar::new(),
            stop: AtomicBool::new(false),
            flusher_running: AtomicBool::new(false),
        });
        let worker = Arc::clone(&shared);
        let handle = match std::thread::Builder::new()
            .name("studiofs-access-touch".to_owned())
            .spawn(move || worker.run_flusher())
        {
            Ok(handle) => {
                shared.flusher_running.store(true, Ordering::Release);
                Some(handle)
            }
            Err(error) => {
                warn!(
                    error = ?error,
                    "failed to spawn access-touch flusher; falling back to inline flush on reads"
                );
                None
            }
        };
        Self {
            shared,
            handle: Mutex::new(handle),
        }
    }

    fn stop_and_join(&self) {
        {
            // Set under the pending lock so a flusher about to wait cannot miss it.
            let _pending = self.shared.pending.lock();
            self.shared.stop.store(true, Ordering::Release);
        }
        self.shared.wake.notify_all();
        if let Some(handle) = self.handle.lock().take()
            && handle.join().is_err()
        {
            warn!("access-touch flusher thread panicked");
        }
        self.shared.flusher_running.store(false, Ordering::Release);
    }
}

impl PendingAccessTouches {
    fn new() -> Self {
        let pending = Self {
            object_ids: Vec::new(),
            object_set: HashSet::new(),
            last_flush_at: Instant::now(),
            failed_flushes: 0,
            next_retry_at: None,
            flush_requested: false,
        };
        pending.debug_assert_consistent();
        pending
    }

    fn enqueue(&mut self, object_id: u64) {
        if self.object_set.insert(object_id) {
            self.object_ids.push(object_id);
        }
        self.debug_assert_consistent();
    }

    fn forget_many(&mut self, object_ids: &[u64]) {
        let mut removed_any = false;
        for object_id in object_ids {
            removed_any |= self.object_set.remove(object_id);
        }
        if !removed_any {
            return;
        }
        self.object_ids
            .retain(|candidate| self.object_set.contains(candidate));
        self.debug_assert_consistent();
    }

    fn take_all(&mut self) -> Vec<u64> {
        self.object_set.clear();
        let drained = std::mem::take(&mut self.object_ids);
        self.debug_assert_consistent();
        drained
    }

    /// Marks a flush as requested when a batch is due and none is already
    /// requested; returns whether the flusher thread should be woken.
    fn request_flush_if_due(&mut self, now: Instant) -> bool {
        if self.flush_requested || self.object_ids.is_empty() {
            return false;
        }
        if let Some(next_retry) = self.next_retry_at
            && now < next_retry
        {
            return false;
        }
        let due = self.object_ids.len() >= ACCESS_TOUCH_BATCH_SIZE
            || now.duration_since(self.last_flush_at) >= ACCESS_TOUCH_FLUSH_INTERVAL;
        self.flush_requested |= due;
        due
    }

    fn take_ready_for_flush(&mut self, force: bool, now: Instant) -> Option<Vec<u64>> {
        self.flush_requested = false;
        if self.object_ids.is_empty() {
            return None;
        }
        if !force {
            if let Some(next_retry) = self.next_retry_at
                && now < next_retry
            {
                return None;
            }
            let should_flush = self.object_ids.len() >= ACCESS_TOUCH_BATCH_SIZE
                || now.duration_since(self.last_flush_at) >= ACCESS_TOUCH_FLUSH_INTERVAL;
            if !should_flush {
                return None;
            }
        }
        self.last_flush_at = now;
        Some(self.take_all())
    }

    fn requeue_after_failure(&mut self, object_ids: Vec<u64>) {
        for object_id in object_ids {
            self.enqueue(object_id);
        }
        self.failed_flushes = self.failed_flushes.saturating_add(1);
        let exp = self
            .failed_flushes
            .saturating_sub(1)
            .min(ACCESS_TOUCH_RETRY_MAX_EXPONENT);
        let delay_ms = ACCESS_TOUCH_RETRY_BASE_BACKOFF_MS.saturating_mul(1_u64 << exp);
        self.next_retry_at = Some(Instant::now() + Duration::from_millis(delay_ms));
        self.last_flush_at = Instant::now();
    }

    fn record_flush_success(&mut self) {
        self.failed_flushes = 0;
        self.next_retry_at = None;
    }

    fn debug_assert_consistent(&self) {
        debug_assert_eq!(
            self.object_ids.len(),
            self.object_set.len(),
            "pending touch queue lost set/vector parity"
        );
        debug_assert!(
            self.object_ids
                .iter()
                .all(|object_id| self.object_set.contains(object_id)),
            "pending touch queue contains object ids missing from the dedupe set"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::local::contract_tests::assert_local_payload_backend_contract;
    use crate::local::{LocalPayloadBackend, LocalPayloadBackendError, LocalPayloadLifecycleState};
    use crate::local::{LocalPayloadOrigin, LocalPayloadUploadState};

    #[test]
    fn filesystem_space_reads_existing_path_without_creating_missing_path() {
        let root = studiofs_test_support::workspace_target_tempdir("cache-space-");
        let (available, total) = filesystem_space(root.path()).unwrap();
        assert!(total > 0 && available <= total);
        let missing = root.path().join("missing");
        assert!(filesystem_space(&missing).is_err());
        assert!(!missing.exists());
    }

    fn create_v3_marker(layout: &LocalPayloadLayout) {
        layout.provision().unwrap();
    }

    #[test]
    fn foreground_eviction_coalesces_and_bounds_sync_barriers() {
        // Preserve both a shared-shard fixture and a fixture with 129 distinct shards.
        for (object_ids, expected_shards, file_syncs, dir_syncs) in [
            (vec![107, 632], 1, 3, 5),
            ((1..=129).collect::<Vec<_>>(), 129, 4, 134),
        ] {
            assert_eq!(
                object_ids
                    .iter()
                    .map(|&id| LocalPayloadLayout::payload_shard(id))
                    .collect::<HashSet<_>>()
                    .len(),
                expected_shards,
                "eviction barrier fixture shard distribution changed; update object IDs"
            );
            for sync_mode in [LocalPayloadSyncMode::Durable, LocalPayloadSyncMode::Fast] {
                let temp = studiofs_test_support::workspace_target_tempdir("remove-");
                let layout = LocalPayloadLayout::from_cache_root(temp.path());
                create_v3_marker(&layout);
                let backend = LocalPayloadBackendRuntime::open_with_reconcile_mode(
                    LocalPayloadBackendConfig {
                        cache_root: temp.path().to_path_buf(),
                        volume_uuid: [0x54; 16],
                    },
                    Some(object_ids.len() as u64),
                    sync_mode,
                    LocalPayloadWriteMode::Buffered,
                    LocalPayloadStartupReconcileMode::Lightweight,
                )
                .unwrap();
                for &object_id in &object_ids {
                    backend.put(object_id, b"x", true).unwrap();
                }
                let before = backend.payload_store.sync_barrier_snapshot();
                let incoming = vec![0x54; object_ids.len()];

                backend.put(1_000_000, &incoming, false).unwrap();

                let after = backend.payload_store.sync_barrier_snapshot();
                assert_eq!(
                    (
                        after.per_put_file_sync_calls - before.per_put_file_sync_calls,
                        after.per_put_dir_sync_calls - before.per_put_dir_sync_calls,
                    ),
                    if sync_mode == LocalPayloadSyncMode::Durable {
                        (file_syncs, dir_syncs)
                    } else {
                        (0, 0)
                    },
                    "foreground eviction must coalesce shards and split after 128 objects"
                );
                assert!(object_ids.iter().all(|&id| {
                    !backend.contains(id) && !layout.payload_object_path(id).exists()
                }));
                assert_eq!(
                    backend.get_for_upload(1_000_000).unwrap().as_ref(),
                    incoming
                );
                assert!(
                    std::fs::read_dir(layout.tmp_dir.join(LOCAL_PAYLOAD_BATCH_INTENT_DIR))
                        .unwrap()
                        .next()
                        .is_none()
                );
            }
        }
    }

    #[test]
    fn absent_removal_skips_durable_mutations_and_clears_runtime_state() {
        for sync_mode in [LocalPayloadSyncMode::Durable, LocalPayloadSyncMode::Fast] {
            let temp = studiofs_test_support::workspace_target_tempdir("remove-");
            let layout = LocalPayloadLayout::from_cache_root(temp.path());
            create_v3_marker(&layout);
            let backend = LocalPayloadBackendRuntime::open_with_budget_and_sync_mode(
                LocalPayloadBackendConfig {
                    cache_root: temp.path().to_path_buf(),
                    volume_uuid: [0x54; 16],
                },
                None,
                sync_mode,
            )
            .unwrap();
            // Simulate stale runtime state after the file and index ownership are gone.
            backend.payload_store.put(99, b"stale").unwrap();
            let mut out = [0; 5];
            assert_eq!(backend.payload_store.read_into(99, 0, &mut out), Some(5));
            std::fs::remove_file(layout.payload_object_path(99)).unwrap();
            backend.pin(99);
            backend.access_touch.shared.pending.lock().enqueue(99);
            let before = backend.payload_store.sync_barrier_snapshot();
            backend.fail_next_index_write_for_test();
            backend.payload_store.fail_next_remove_for_test(99);

            backend.remove(99).unwrap();
            backend.remove_batch(&[99, 100]).unwrap();
            assert!(!backend.is_runtime_pinned(99));
            assert!(
                backend
                    .access_touch
                    .shared
                    .pending
                    .lock()
                    .object_ids
                    .is_empty()
            );
            assert_eq!(backend.payload_store.read_into(99, 0, &mut out), None);
            let after = backend.payload_store.sync_barrier_snapshot();
            assert_eq!(
                after.per_put_file_sync_calls,
                before.per_put_file_sync_calls
            );
            assert_eq!(after.per_put_dir_sync_calls, before.per_put_dir_sync_calls);
            assert!(
                std::fs::read_dir(layout.tmp_dir.join(LOCAL_PAYLOAD_BATCH_INTENT_DIR))
                    .unwrap()
                    .next()
                    .is_none()
            );
            assert!(
                backend.index.remove(100).is_err(),
                "absent removal wrote the index"
            );
            backend.put(99, b"stale", true).unwrap();
            assert!(
                matches!(backend.remove(99), Err(LocalPayloadBackendError::Io(_))),
                "absent removal dispatched unlink and consumed its failure hook"
            );
        }
    }

    #[test]
    fn absent_batch_uses_one_index_read_transaction() {
        let temp = studiofs_test_support::workspace_target_tempdir("remove-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);
        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x54; 16],
        })
        .unwrap();
        let before = backend
            .index
            .lookup_read_transactions
            .load(Ordering::Relaxed);

        backend.remove_batch(&[99, 100, 101, 99]).unwrap();
        assert_eq!(
            backend
                .index
                .lookup_read_transactions
                .load(Ordering::Relaxed)
                - before,
            1
        );
    }

    #[test]
    fn absence_probe_errors_do_not_mutate_removal_state() {
        let temp = studiofs_test_support::workspace_target_tempdir("remove-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);
        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x54; 16],
        })
        .unwrap();
        backend.pin(90);
        let before = backend.payload_store.sync_barrier_snapshot();
        backend.index.fail_next_read_for_test();

        assert!(matches!(
            backend.remove(90),
            Err(LocalPayloadBackendError::Other(_))
        ));
        assert!(backend.is_runtime_pinned(90));
        #[cfg(unix)]
        {
            let path = layout.payload_object_path(90);
            let shard = path.parent().unwrap();
            std::fs::create_dir_all(shard.parent().unwrap()).unwrap();
            std::os::unix::fs::symlink(shard.file_name().unwrap(), shard).unwrap();
            assert!(matches!(
                backend.remove(90),
                Err(LocalPayloadBackendError::Io(_))
            ));
            assert!(backend.is_runtime_pinned(90));
        }
        let after = backend.payload_store.sync_barrier_snapshot();
        assert_eq!(
            after.per_put_file_sync_calls,
            before.per_put_file_sync_calls
        );
        assert_eq!(after.per_put_dir_sync_calls, before.per_put_dir_sync_calls);
        assert!(
            std::fs::read_dir(layout.tmp_dir.join(LOCAL_PAYLOAD_BATCH_INTENT_DIR))
                .unwrap()
                .next()
                .is_none()
        );
    }

    #[test]
    fn unlink_failure_reports_error_and_recovers_without_harming_indexed_payloads() {
        for sync_mode in [LocalPayloadSyncMode::Durable, LocalPayloadSyncMode::Fast] {
            for operation in ["single", "batch", "eviction"] {
                let temp = studiofs_test_support::workspace_target_tempdir("remove-");
                let layout = LocalPayloadLayout::from_cache_root(temp.path());
                create_v3_marker(&layout);
                let config = LocalPayloadBackendConfig {
                    cache_root: temp.path().to_path_buf(),
                    volume_uuid: [0x54; 16],
                };
                let backend = LocalPayloadBackendRuntime::open_with_reconcile_mode(
                    config.clone(),
                    None,
                    sync_mode,
                    LocalPayloadWriteMode::Buffered,
                    LocalPayloadStartupReconcileMode::Lightweight,
                )
                .unwrap();
                backend.put(90, b"blocked", true).unwrap();
                backend.put(91, b"removed", true).unwrap();
                backend.put(92, b"indexed", false).unwrap();
                backend.put(93, b"pinned!", true).unwrap();
                backend.pin(93);
                assert_eq!(backend.get(90).unwrap().as_ref(), b"blocked");
                if operation == "eviction" {
                    // Finish any in-flight read touch before eviction snapshots its
                    // cutoff. Eviction drains any touches still queued.
                    backend.access_touch.stop_and_join();
                }
                backend.payload_store.fail_next_remove_for_test(90);
                let before = backend.payload_store.sync_barrier_snapshot();

                let result = match operation {
                    "single" => backend.remove(90),
                    "batch" => backend.remove_batch(&[90, 91]),
                    _ => backend.evict_to_target_bytes(7, "removal").map(|_| ()),
                };
                assert!(
                    matches!(result, Err(LocalPayloadBackendError::Io(ref error))
                    if error.kind() == io::ErrorKind::PermissionDenied),
                    "{sync_mode:?} {operation} reported clean removal: {result:?}"
                );
                assert_eq!(
                    std::fs::read(layout.payload_object_path(90)).unwrap(),
                    b"blocked"
                );
                assert!(backend.index.get_entry(90).unwrap().is_none());
                assert!(!backend.contains(90));
                assert_eq!(
                    backend.lifecycle_state(90),
                    LocalPayloadLifecycleState::Missing
                );
                if operation != "single" {
                    assert!(!layout.payload_object_path(91).exists());
                    assert!(backend.index.get_entry(91).unwrap().is_none());
                }
                let intent_dir = layout.tmp_dir.join(LOCAL_PAYLOAD_BATCH_INTENT_DIR);
                let intents = std::fs::read_dir(&intent_dir)
                    .unwrap()
                    .map(|entry| entry.unwrap().path())
                    .collect::<Vec<_>>();
                assert_eq!(intents.len(), 1);
                let intent = std::fs::read_to_string(&intents[0]).unwrap();
                assert!(intent.contains("object=90|final_hex="));
                assert!(!intent.contains("temp_hex="));
                assert_eq!(backend.get(92).unwrap().as_ref(), b"indexed");
                assert_eq!(backend.get(93).unwrap().as_ref(), b"pinned!");
                assert!(backend.is_runtime_pinned(93));
                assert!(!backend.is_evictable(93));
                let after = backend.payload_store.sync_barrier_snapshot();
                let shard_count = if operation == "single" { 1 } else { 2 };
                assert_eq!(
                    after.per_put_file_sync_calls - before.per_put_file_sync_calls,
                    u64::from(sync_mode == LocalPayloadSyncMode::Durable)
                );
                assert_eq!(
                    after.per_put_dir_sync_calls - before.per_put_dir_sync_calls,
                    if sync_mode == LocalPayloadSyncMode::Durable {
                        1 + shard_count
                    } else {
                        0
                    }
                );
                drop(backend);

                for _ in 0..2 {
                    let reopened = LocalPayloadBackendRuntime::open_with_reconcile_mode(
                        config.clone(),
                        None,
                        sync_mode,
                        LocalPayloadWriteMode::Buffered,
                        LocalPayloadStartupReconcileMode::Lightweight,
                    )
                    .unwrap();
                    assert!(!layout.payload_object_path(90).exists());
                    assert!(std::fs::read_dir(&intent_dir).unwrap().next().is_none());
                    assert_eq!(reopened.get_for_upload(92).unwrap().as_ref(), b"indexed");
                    assert_eq!(reopened.get(93).unwrap().as_ref(), b"pinned!");
                    assert!(reopened.index.get_entry(92).unwrap().is_some());
                    reopened.remove(90).unwrap();
                    reopened.remove_batch(&[90, 91]).unwrap();
                    reopened.remove(999).unwrap();
                    reopened.remove_batch(&[]).unwrap();
                }
            }
        }
    }

    #[test]
    fn failed_removal_intent_preserves_payload_and_index() {
        for sync_mode in [LocalPayloadSyncMode::Durable, LocalPayloadSyncMode::Fast] {
            let temp = studiofs_test_support::workspace_target_tempdir("remove-");
            let layout = LocalPayloadLayout::from_cache_root(temp.path());
            create_v3_marker(&layout);
            let backend = LocalPayloadBackendRuntime::open_with_budget_and_sync_mode(
                LocalPayloadBackendConfig {
                    cache_root: temp.path().to_path_buf(),
                    volume_uuid: [0x54; 16],
                },
                None,
                sync_mode,
            )
            .unwrap();
            backend.put(90, b"indexed", false).unwrap();
            backend.pin(90);
            std::fs::remove_dir(layout.tmp_dir.join(LOCAL_PAYLOAD_BATCH_INTENT_DIR)).unwrap();

            assert!(
                backend.remove(90).is_err(),
                "removal proceeded without recovery evidence"
            );
            assert!(backend.contains(90));
            assert_eq!(backend.get_for_upload(90).unwrap().as_ref(), b"indexed");
            assert!(backend.index.get_entry(90).unwrap().is_some());
            assert!(backend.is_runtime_pinned(90));
        }
    }

    #[test]
    fn failed_index_removal_preserves_payloads_until_intent_recovery() {
        for sync_mode in [LocalPayloadSyncMode::Durable, LocalPayloadSyncMode::Fast] {
            for operation in ["single", "batch", "eviction"] {
                let temp = studiofs_test_support::workspace_target_tempdir("remove-");
                let layout = LocalPayloadLayout::from_cache_root(temp.path());
                create_v3_marker(&layout);
                let backend = LocalPayloadBackendRuntime::open_with_budget_and_sync_mode(
                    LocalPayloadBackendConfig {
                        cache_root: temp.path().to_path_buf(),
                        volume_uuid: [0x54; 16],
                    },
                    None,
                    sync_mode,
                )
                .unwrap();
                backend.put(90, b"indexed", true).unwrap();
                backend.put(91, b"another", false).unwrap();
                backend.pin(91);
                backend.fail_next_index_write_for_test();
                let result = match operation {
                    "single" => backend.remove(90),
                    "batch" => backend.remove_batch(&[90, 91]),
                    _ => backend.evict_to_target_bytes(7, "removal").map(|_| ()),
                };
                assert!(
                    matches!(result, Err(LocalPayloadBackendError::Other(_))),
                    "{result:?}"
                );
                assert_eq!(backend.get(90).unwrap().as_ref(), b"indexed");
                assert_eq!(backend.get_for_upload(91).unwrap().as_ref(), b"another");
                assert!(backend.index.get_entry(90).unwrap().is_some());
                assert!(backend.index.get_entry(91).unwrap().is_some());
                assert!(backend.is_runtime_pinned(91));
                assert_eq!(backend.storage_stats().current_bytes, 14);
                let intent_dir = layout.tmp_dir.join(LOCAL_PAYLOAD_BATCH_INTENT_DIR);
                assert_eq!(
                    std::fs::read_dir(&intent_dir).unwrap().count(),
                    1,
                    "an index commit error can leave durable changes; keep recovery ownership"
                );
                reconcile_startup_state(
                    &layout,
                    &backend.index,
                    LocalPayloadStartupReconcileMode::Lightweight,
                )
                .unwrap();
                assert!(std::fs::read_dir(&intent_dir).unwrap().next().is_none());
                assert_eq!(backend.get(90).unwrap().as_ref(), b"indexed");
                assert_eq!(backend.get_for_upload(91).unwrap().as_ref(), b"another");
                backend.remove_batch(&[90, 91]).unwrap();
                assert!(!backend.contains(90));
                assert!(!backend.contains(91));
                assert!(!backend.is_runtime_pinned(91));
                assert_eq!(backend.storage_stats().current_bytes, 0);
            }
        }
    }

    #[test]
    fn live_removal_retry_and_reindexed_payload_survive_intent_replay() {
        for sync_mode in [LocalPayloadSyncMode::Durable, LocalPayloadSyncMode::Fast] {
            let temp = studiofs_test_support::workspace_target_tempdir("remove-");
            let layout = LocalPayloadLayout::from_cache_root(temp.path());
            create_v3_marker(&layout);
            let config = LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x54; 16],
            };
            let backend = LocalPayloadBackendRuntime::open_with_budget_and_sync_mode(
                config.clone(),
                None,
                sync_mode,
            )
            .unwrap();
            backend.payload_store.put(88, b"file-only").unwrap();
            backend.remove_batch(&[999, 88]).unwrap();
            assert!(!layout.payload_object_path(88).exists());
            #[cfg(unix)]
            {
                let path = layout.payload_object_path(88);
                std::os::unix::fs::symlink("missing-target", &path).unwrap();
                backend.remove_batch(&[999, 88]).unwrap();
                assert_eq!(
                    std::fs::symlink_metadata(path).unwrap_err().kind(),
                    io::ErrorKind::NotFound
                );
            }
            backend.put(89, b"index-only", true).unwrap();
            std::fs::remove_file(layout.payload_object_path(89)).unwrap();
            backend.remove_batch(&[999, 89]).unwrap();
            assert!(backend.index.get_entry(89).unwrap().is_none());
            if sync_mode == LocalPayloadSyncMode::Durable {
                backend.put(87, b"barrier-retry", true).unwrap();
                let path = layout.payload_object_path(87);
                backend
                    .payload_store
                    .fail_next_directory_sync_for_test(path.parent().unwrap());
                assert!(backend.remove(87).is_err());
                assert!(!path.exists());
                let intent_dir = layout.tmp_dir.join(LOCAL_PAYLOAD_BATCH_INTENT_DIR);
                assert_eq!(std::fs::read_dir(&intent_dir).unwrap().count(), 1);
                let before = backend.payload_store.sync_barrier_snapshot();
                backend.remove(87).unwrap();
                let after = backend.payload_store.sync_barrier_snapshot();
                assert_eq!(
                    after.per_put_file_sync_calls,
                    before.per_put_file_sync_calls
                );
                assert_eq!(after.per_put_dir_sync_calls, before.per_put_dir_sync_calls);
                assert_eq!(
                    std::fs::read_dir(intent_dir).unwrap().count(),
                    1,
                    "an absent retry must not retire the marker for a failed deletion barrier"
                );
            }
            backend.put(90, b"retried", true).unwrap();
            backend.put(91, b"indexed", true).unwrap();
            backend.payload_store.fail_next_remove_for_test(90);
            assert!(backend.remove(90).is_err());
            backend.remove(90).unwrap();
            assert!(!layout.payload_object_path(90).exists());
            backend.payload_store.fail_next_remove_for_test(91);
            assert!(backend.remove(91).is_err());
            backend.put(91, b"indexed", false).unwrap();
            drop(backend);

            let reopened = LocalPayloadBackendRuntime::open_with_reconcile_mode(
                config,
                None,
                sync_mode,
                LocalPayloadWriteMode::Buffered,
                LocalPayloadStartupReconcileMode::Lightweight,
            )
            .unwrap();
            assert!(!layout.payload_object_path(90).exists());
            assert_eq!(reopened.get_for_upload(91).unwrap().as_ref(), b"indexed");
            assert!(
                std::fs::read_dir(layout.tmp_dir.join(LOCAL_PAYLOAD_BATCH_INTENT_DIR))
                    .unwrap()
                    .next()
                    .is_none()
            );
        }
    }

    #[test]
    fn empty_root_has_no_runtime_backend() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let detection = detect_cache_backends(temp.path()).unwrap();

        assert!(!detection.has_runtime_layout());
        assert!(!detection.index_exists);
        assert!(!detection.payload_objects_dir_exists);
        assert!(!detection.upload_objects_dir_exists);
        assert!(!detection.tmp_dir_exists);
        assert!(!detection.index_dir_exists);
        assert!(detection.needs_runtime_provisioning());
        assert_eq!(detection.runtime_backend(), None);
    }

    #[test]
    fn detects_current_runtime_layout() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let detection = detect_cache_backends(temp.path()).unwrap();
        assert!(detection.has_runtime_layout());
        assert!(!detection.index_exists);
        assert!(detection.payload_objects_dir_exists);
        assert!(detection.upload_objects_dir_exists);
        assert!(detection.tmp_dir_exists);
        assert!(detection.index_dir_exists);
        assert!(!detection.needs_runtime_provisioning());
        assert_eq!(
            detection.runtime_backend(),
            Some(LocalPayloadBackendKind::Current)
        );
    }

    #[test]
    fn partial_runtime_layout_is_not_reported_as_current_backend() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        std::fs::create_dir_all(&layout.index_dir).unwrap();

        let detection = detect_cache_backends(temp.path()).unwrap();
        assert!(detection.has_runtime_layout());
        assert!(!detection.has_complete_runtime_layout());
        assert!(detection.needs_runtime_provisioning());
        assert_eq!(detection.runtime_backend(), None);
    }

    #[test]
    fn local_payload_backend_requires_runtime_dirs() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let err = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0xAB; 16],
        })
        .unwrap_err();
        assert!(matches!(
            err,
            LocalPayloadBackendOpenError::IncompleteRuntimeLayout { .. }
        ));
    }

    #[test]
    fn local_payload_backend_satisfies_local_payload_backend_contract() {
        assert_local_payload_backend_contract(|| {
            let temp = studiofs_test_support::workspace_target_tempdir("test-");
            let layout = LocalPayloadLayout::from_cache_root(temp.path());
            create_v3_marker(&layout);
            let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0xCA; 16],
            })
            .unwrap();
            (backend, temp)
        });
    }

    #[test]
    fn local_payload_backend_roundtrips_payload_and_index_state() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0xCD; 16],
        })
        .unwrap();
        backend.put(42, b"payload", false).unwrap();
        backend.sync_data().unwrap();
        assert_eq!(backend.get_for_upload(42).unwrap().as_ref(), b"payload");
        assert_eq!(
            backend.lifecycle_state(42),
            LocalPayloadLifecycleState::Dirty
        );
        assert_eq!(backend.dirty_object_ids(), vec![42]);
    }

    #[test]
    fn downloaded_fill_preserves_existing_local_payload_ownership() {
        let temp = studiofs_test_support::workspace_target_tempdir("download-fill-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);
        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0xCD; 16],
        })
        .unwrap();
        backend.put(1, b"scene", false).unwrap();
        backend.put(2, b"scene", false).unwrap();
        backend.mark_uploading(2).unwrap();
        backend
            .put_scratch_batch(&[LocalPayloadPut {
                object_id: 3,
                data: Bytes::from_static(b"scene"),
                evictable: false,
            }])
            .unwrap();
        backend
            .put_batch(&[1, 2, 3, 4].map(|object_id| LocalPayloadPut {
                object_id,
                data: Bytes::from_static(b"scene"),
                evictable: true,
            }))
            .unwrap();
        assert_eq!(
            backend.lifecycle_state(1),
            LocalPayloadLifecycleState::Dirty
        );
        assert_eq!(
            backend.lifecycle_state(2),
            LocalPayloadLifecycleState::Uploading
        );
        assert_eq!(
            backend.object_stats(3).unwrap().origin,
            LocalPayloadOrigin::Scratch
        );
        assert!(backend.is_evictable(4));
        for id in 1..=3 {
            let before = backend.object_stats(id).unwrap();
            backend.put_with_checksum(id, b"scene", true, None).unwrap();
            assert_eq!(backend.object_stats(id).unwrap(), before);
            assert_eq!(backend.get(id).unwrap().as_ref(), b"scene");
        }
    }

    #[test]
    fn cleanup_unpinned_holds_mutation_gate_during_companion_removal() {
        let temp = studiofs_test_support::workspace_target_tempdir("cleanup-gate-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);
        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0xCD; 16],
        })
        .unwrap();
        backend.put(1, b"one", true).unwrap();
        backend.put(2, b"two", true).unwrap();
        backend.pin(2);
        let removed = backend
            .cleanup_unpinned(&[1, 2], PayloadCleanup::Evict, &mut |id| {
                assert_eq!(id, 1);
                assert!(backend.payload_mutation_gates[1].try_lock().is_none());
                assert!(backend.payload_mutation_gates[3].try_lock().is_some());
                Ok(true)
            })
            .unwrap();
        assert_eq!(removed, [1]);
        assert!(!backend.contains(1));
        assert!(backend.contains(2));
        backend.unpin(2);
    }

    #[test]
    fn evict_truncated_download_protects_pins_replacements_and_dirty_bytes() {
        let temp = studiofs_test_support::workspace_target_tempdir("short-download-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);
        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0xCD; 16],
        })
        .unwrap();
        let evict = || backend.evict_truncated_download(1, 5).unwrap();
        backend.put(1, b"x", true).unwrap();
        backend.pin(1);
        assert_eq!(evict(), CorruptEvictionOutcome::NotEligible);
        backend.unpin(1);
        backend.put(1, b"hello", true).unwrap();
        assert_eq!(evict(), CorruptEvictionOutcome::NotCorrupt);
        assert_eq!(backend.get(1).unwrap().as_ref(), b"hello");
        backend.put(1, b"mine", false).unwrap();
        assert_eq!(evict(), CorruptEvictionOutcome::NotEligible);
        assert_eq!(backend.get(1).unwrap().as_ref(), b"mine");
    }

    #[test]
    fn evict_corrupt_rechecks_rewrite_and_upload_state() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);
        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0xCD; 16],
        })
        .unwrap();
        let path = layout.payload_object_path(1);
        let hello_xxh64 = 0x26c7827d889f6da3;
        let observe = || ObservedPayload::from(&backend.index.get_entry(1).unwrap().unwrap());

        backend
            .put_with_checksum(1, b"hello", true, Some(hello_xxh64))
            .unwrap();
        let entry = backend.index.get_entry(1).unwrap().unwrap();
        let observed = ObservedPayload::from(&entry);
        std::fs::write(&path, b"HELLO").unwrap();
        assert_eq!(
            backend.check_scrub_entry(&entry).unwrap(),
            ScrubCheck::Checksum
        );
        backend
            .put_with_checksum(1, b"hello", true, Some(hello_xxh64))
            .unwrap();
        assert_eq!(
            backend.evict_corrupt(1, &observed).unwrap(),
            CorruptEvictionOutcome::Changed
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"hello");

        let observed = observe();
        assert_eq!(
            backend.evict_corrupt(1, &observed).unwrap(),
            CorruptEvictionOutcome::NotCorrupt
        );
        std::fs::write(&path, b"HELLO").unwrap();
        backend.pin(1);
        assert_eq!(
            backend.evict_corrupt(1, &observed).unwrap(),
            CorruptEvictionOutcome::NotEligible
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"HELLO");
        backend.unpin(1);

        backend.put(1, b"hello", false).unwrap();
        let dirty = backend.index.get_entry(1).unwrap().unwrap();
        assert_eq!(dirty.lifecycle, LocalPayloadLifecycleState::Dirty);
        assert_eq!(dirty.xxh64, None);
        backend.put_scrub_refetch(1, b"remote", None).unwrap();
        assert!(backend.index.get_entry(1).unwrap().unwrap() == dirty);
        assert_eq!(std::fs::read(&path).unwrap(), b"hello");
        std::fs::write(&path, b"HELLO").unwrap();
        // A scan can still hold the uploaded row after the payload becomes Dirty.
        assert_eq!(entry.xxh64, Some(hello_xxh64));
        assert_eq!(
            backend.check_scrub_entry(&entry).unwrap(),
            ScrubCheck::Skipped
        );
        assert_eq!(
            backend.evict_corrupt(1, &observe()).unwrap(),
            CorruptEvictionOutcome::NotEligible
        );
        backend.mark_uploading(1).unwrap();
        assert_eq!(
            backend.evict_corrupt(1, &observed).unwrap(),
            CorruptEvictionOutcome::NotEligible
        );
        assert_eq!(std::fs::read(&path).unwrap(), b"HELLO");
        assert_eq!(backend.storage_stats().dirty_bytes, 5);
    }

    #[test]
    fn evict_corrupt_holds_stripe_from_recheck_through_removal() {
        use std::sync::mpsc::sync_channel;

        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);
        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0xCD; 16],
        })
        .unwrap();
        let path = layout.payload_object_path(1);
        backend
            .put_with_checksum(1, b"hello", true, Some(0x26c7827d889f6da3))
            .unwrap();
        let observed = ObservedPayload::from(&backend.index.get_entry(1).unwrap().unwrap());
        std::fs::write(&path, b"HELLO").unwrap();

        let (checked_tx, checked_rx) = sync_channel(1);
        let (resume_tx, resume_rx) = sync_channel(1);
        *backend.pause_after_corrupt_check.lock() = Some((checked_tx, resume_rx));
        std::thread::scope(|scope| {
            let evict = scope.spawn(|| backend.evict_corrupt(1, &observed));
            checked_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("evict_corrupt did not reach its post-check pause");
            let (gate_probe_tx, gate_probe_rx) = sync_channel(1);
            *backend.payload_gate_probe.lock() = Some(gate_probe_tx);
            let rewrite = scope.spawn(|| backend.put(1, b"world", true));
            let blocked = gate_probe_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("rewrite did not attempt its mutation gate");
            assert!(blocked, "rewrite must wait for evict_corrupt's stripe");
            let _ = resume_tx.send(());
            assert_eq!(
                evict.join().unwrap().unwrap(),
                CorruptEvictionOutcome::Evicted
            );
            rewrite.join().unwrap().unwrap();
        });
        assert_eq!(std::fs::read(&path).unwrap(), b"world");
        assert!(backend.index.get_entry(1).unwrap().is_some());
    }

    #[test]
    fn evict_corrupt_discards_handle_reopened_before_unlink() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let backend = small_budget_backend(temp.path());
        backend
            .put_with_checksum(1, b"hello", true, Some(0x26c7827d889f6da3))
            .unwrap();
        let observed = ObservedPayload::from(&backend.index.get_entry(1).unwrap().unwrap());
        std::fs::write(backend.layout.payload_object_path(1), b"HELLO").unwrap();
        backend.payload_store.reopen_before_remove_for_test(1);
        assert_eq!(
            backend.evict_corrupt(1, &observed).unwrap(),
            CorruptEvictionOutcome::Evicted
        );
        assert!(backend.payload_store.get(1).is_none());
    }

    #[test]
    fn evict_corrupt_removes_bad_missing_and_short_payloads_with_accounting() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);
        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0xCD; 16],
        })
        .unwrap();

        for fault in [Some(b"HELLO".as_slice()), None, Some(b"he".as_slice())] {
            backend
                .put_with_checksum(1, b"hello", true, Some(0x26c7827d889f6da3))
                .unwrap();
            let observed = ObservedPayload::from(&backend.index.get_entry(1).unwrap().unwrap());
            let path = layout.payload_object_path(1);
            match fault {
                Some(bytes) => std::fs::write(&path, bytes).unwrap(),
                None => std::fs::remove_file(&path).unwrap(),
            }
            assert_eq!(backend.storage_stats().current_bytes, 5);
            assert_eq!(backend.storage_stats().evictable_bytes, 5);
            assert_eq!(
                backend.evict_corrupt(1, &observed).unwrap(),
                CorruptEvictionOutcome::Evicted
            );
            assert!(!path.exists());
            assert!(backend.index.get_entry(1).unwrap().is_none());
            assert_eq!(backend.storage_stats(), LocalPayloadStorageStats::default());
        }
    }

    #[test]
    fn payload_checksum_follows_upload_identity_and_rewrites() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);
        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0xCD; 16],
        })
        .unwrap();
        let checksum = |id| backend.index.get_entry(id).unwrap().unwrap().xxh64;
        let hello_xxh64 = 0x26c7827d889f6da3;

        backend
            .put_scrub_refetch(2, b"hello", Some(hello_xxh64))
            .unwrap();
        backend.put_scrub_refetch(2, b"world", None).unwrap();
        assert_eq!(backend.get(2).unwrap().as_ref(), b"hello");
        assert_eq!(checksum(2), Some(hello_xxh64));

        backend.put(1, b"hello", false).unwrap();
        assert_eq!(checksum(1), None);
        let order = backend.mark_uploading_with_order(1).unwrap().unwrap();
        assert_eq!(checksum(1), None);
        backend
            .mark_uploaded_with_checksum(1, order, 5, hello_xxh64)
            .unwrap();
        assert_eq!(checksum(1), Some(hello_xxh64));

        backend.put(1, b"world", false).unwrap();
        assert_eq!(checksum(1), None);
        backend
            .mark_uploaded_with_checksum(1, order, 5, hello_xxh64)
            .unwrap();
        assert_eq!(checksum(1), None);

        backend.put(1, b"world", false).unwrap();
        let order = backend.mark_uploading_with_order(1).unwrap().unwrap();
        backend
            .mark_uploaded_with_checksum(1, order, 4, hello_xxh64)
            .unwrap();
        assert_eq!(checksum(1), None);

        backend
            .put_with_checksum(1, b"hello", true, Some(hello_xxh64))
            .unwrap();
        assert_eq!(checksum(1), Some(hello_xxh64));
        backend
            .put_batch(&[LocalPayloadPut {
                object_id: 1,
                data: Bytes::from_static(b"world"),
                evictable: true,
            }])
            .unwrap();
        assert_eq!(checksum(1), None);

        backend
            .put_with_checksum(1, b"hello", true, Some(hello_xxh64))
            .unwrap();
        backend
            .stop_next_put_before_index
            .store(true, Ordering::Relaxed);
        assert!(backend.put(1, b"world", false).is_err());
        drop(backend);
        let index = CacheIndex::open(layout.redb_index_path).unwrap();
        assert_eq!(index.get_entry(1).unwrap().unwrap().xxh64, None);
    }

    #[test]
    fn local_payload_fast_sync_mode_skips_payload_store_barriers_on_sync_data() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open_with_budget_and_sync_mode(
            LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0xCE; 16],
            },
            None,
            LocalPayloadSyncMode::Fast,
        )
        .unwrap();
        backend.put(101, b"one", false).unwrap();
        backend.put(102, b"two", false).unwrap();

        let before_sync = backend.payload_store.sync_barrier_snapshot();
        assert_eq!(before_sync.per_put_file_sync_calls, 0);
        assert_eq!(before_sync.per_put_dir_sync_calls, 0);
        assert!(before_sync.pending_grouped_file_syncs >= 2);
        assert!(before_sync.pending_grouped_dir_syncs >= 1);

        backend.sync_data().unwrap();
        let after_sync = backend.payload_store.sync_barrier_snapshot();
        assert_eq!(after_sync.pending_grouped_file_syncs, 0);
        assert_eq!(after_sync.pending_grouped_dir_syncs, 0);
        assert_eq!(after_sync.grouped_file_sync_calls, 0);
        assert_eq!(after_sync.grouped_dir_sync_calls, 0);
    }

    #[test]
    fn redb_recovery_process_exit_replays_dirty_and_uploading_payloads_from_existing_index() {
        const CHILD_ROOT: &str = "STUDIOFS_TEST_PAYLOAD_CRASH_ROOT";
        const INTERRUPTED: i32 = 41;
        let open = |root: &Path| {
            LocalPayloadBackendRuntime::open_with_reconcile_mode(
                LocalPayloadBackendConfig {
                    cache_root: root.to_path_buf(),
                    volume_uuid: [0x41; 16],
                },
                None,
                LocalPayloadSyncMode::Durable,
                LocalPayloadWriteMode::Buffered,
                LocalPayloadStartupReconcileMode::Lightweight,
            )
            .unwrap()
        };

        if let Some(root) = std::env::var_os(CHILD_ROOT) {
            let backend = open(Path::new(&root));
            backend.put(1, b"dirty", false).unwrap();
            backend.put(2, b"uploading", false).unwrap();
            backend.put(3, b"evictable", true).unwrap();
            backend.mark_uploading(1).unwrap();
            backend.mark_upload_failed(1).unwrap();
            backend.mark_uploading(2).unwrap();
            backend.sync_data().unwrap();
            // Exit with the payload index and files still open.
            std::process::exit(INTERRUPTED);
        }

        let dir = studiofs_test_support::workspace_target_tempdir("payload-durability-crash-");
        let layout = LocalPayloadLayout::from_cache_root(dir.path());
        create_v3_marker(&layout);
        let output = studiofs_test_support::output_within(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "runtime::tests::redb_recovery_process_exit_replays_dirty_and_uploading_payloads_from_existing_index",
                ])
                .env(CHILD_ROOT, dir.path()),
            Duration::from_secs(60),
        );
        assert_eq!(output.status.code(), Some(INTERRUPTED), "{output:?}");
        assert!(layout.redb_index_path.is_file());

        let reopened = open(dir.path());
        assert_eq!(reopened.dirty_object_ids(), vec![2, 1]);
        assert_eq!(
            reopened.lifecycle_state(2),
            LocalPayloadLifecycleState::Uploading
        );
        assert_eq!(
            reopened.lifecycle_state(1),
            LocalPayloadLifecycleState::Dirty
        );
        assert_eq!(reopened.get_for_upload(2).unwrap().as_ref(), b"uploading");
        assert_eq!(reopened.get_for_upload(1).unwrap().as_ref(), b"dirty");
        let stats = reopened.storage_stats();
        assert_eq!(stats.current_bytes, 23);
        assert_eq!(stats.dirty_bytes, 14);
        assert_eq!(stats.evictable_bytes, 9);
        assert_eq!(reopened.index.dirty_object_count().unwrap(), 2);
        let candidates = reopened.index.eviction_candidates_page(None, 3).unwrap();
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].object_id, 3);
    }

    #[test]
    fn local_backend_uses_index_state_after_reopen() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x11; 16],
        })
        .unwrap();
        backend.put(1, b"one", false).unwrap();
        backend.put(2, b"two", false).unwrap();
        backend.mark_uploading(2).unwrap();
        backend.sync_data().unwrap();
        drop(backend);

        // Simulate source-of-truth recovery decisions in the redb index.
        let index = CacheIndex::open(&layout.redb_index_path).unwrap();
        index.mark_uploaded(1).unwrap();
        drop(index);

        let reopened = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x11; 16],
        })
        .unwrap();
        assert_eq!(
            reopened.lifecycle_state(1),
            LocalPayloadLifecycleState::Uploaded
        );
        assert_eq!(
            reopened.lifecycle_state(2),
            LocalPayloadLifecycleState::Uploading
        );
        assert_eq!(reopened.dirty_object_ids(), vec![2]);
        let uploaded_stats = reopened.object_stats(1).unwrap();
        assert_eq!(uploaded_stats.origin, LocalPayloadOrigin::Local);
        assert_eq!(uploaded_stats.upload_state, LocalPayloadUploadState::None);
        let pending_stats = reopened.object_stats(2).unwrap();
        assert_eq!(pending_stats.origin, LocalPayloadOrigin::Local);
        assert_eq!(
            pending_stats.upload_state,
            LocalPayloadUploadState::Uploading
        );
    }

    #[test]
    fn local_payload_backend_reopens_existing_index_state() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let existing_backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x12; 16],
        })
        .unwrap();
        existing_backend.put(7, b"legacy-pending", false).unwrap();
        existing_backend.mark_uploading(7).unwrap();
        existing_backend.sync_data().unwrap();
        drop(existing_backend);

        let reopened = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x12; 16],
        })
        .unwrap();
        assert_eq!(
            reopened.lifecycle_state(7),
            LocalPayloadLifecycleState::Uploading
        );
        let stats = reopened.object_stats(7).unwrap();
        assert_eq!(stats.origin, LocalPayloadOrigin::Local);
        assert_eq!(stats.upload_state, LocalPayloadUploadState::Uploading);
        assert_eq!(reopened.dirty_object_ids(), vec![7]);
        assert_eq!(reopened.get(7).unwrap().as_ref(), b"legacy-pending");
    }

    #[test]
    fn local_backend_object_stats_distinguish_local_pending_and_downloaded_cache() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x21; 16],
        })
        .unwrap();
        backend.put(10, b"local-pending", false).unwrap();
        backend.put(11, b"downloaded-cache", true).unwrap();

        assert!(backend.try_object_stats(12).unwrap().is_none());
        assert_eq!(
            backend.try_object_stats(10).unwrap().unwrap().payload_len,
            13
        );
        let ids = [11, 10, 11];
        let expected = ids.map(|id| backend.object_stats(id));
        let reads = || {
            backend
                .index
                .lookup_read_transactions
                .load(std::sync::atomic::Ordering::Relaxed)
        };
        let before = reads();
        assert_eq!(backend.object_stats_batch(&ids), expected);
        assert_eq!(reads() - before, 1);
        let mut rows = Vec::new();
        backend
            .visit_object_stats(&mut |id, stats| rows.push((id, stats)))
            .unwrap();
        assert_eq!(
            rows,
            [(10, expected[1].unwrap()), (11, expected[0].unwrap())]
        );
        backend.pin(11);
        assert_eq!(
            backend.object_stats_batch(&[11]),
            [backend.object_stats(11)]
        );
        backend.unpin(11);
        let pending = backend.object_stats(10).unwrap();
        assert_eq!(pending.origin, LocalPayloadOrigin::Local);
        assert_eq!(pending.upload_state, LocalPayloadUploadState::Pending);
        assert!(pending.last_access_unix_millis > 0);

        let cached = backend.object_stats(11).unwrap();
        assert_eq!(cached.origin, LocalPayloadOrigin::Downloaded);
        assert_eq!(cached.upload_state, LocalPayloadUploadState::None);
        assert!(cached.last_access_unix_millis > 0);
    }

    #[test]
    fn local_backend_get_refreshes_access_order() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x22; 16],
        })
        .unwrap();
        backend.put(10, b"ten", true).unwrap();
        backend.put(11, b"eleven", true).unwrap();
        assert_eq!(backend.get(10).unwrap().as_ref(), b"ten");
        drop(backend);

        let index = CacheIndex::open(&layout.redb_index_path).unwrap();
        assert_eq!(index.access_order_object_ids().unwrap(), vec![11, 10]);
    }

    #[test]
    fn foreground_read_enqueues_access_touch_without_flushing() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x24; 16],
        })
        .unwrap();
        // Stop the real flusher but keep the foreground in "flusher running"
        // mode, so any commit performed by the read itself would be visible.
        backend.access_touch.stop_and_join();
        backend
            .access_touch
            .shared
            .flusher_running
            .store(true, Ordering::Release);
        backend.put(10, b"ten", true).unwrap();
        backend.put(11, b"eleven", true).unwrap();
        let mut out = [0_u8; 2];
        assert_eq!(backend.read_into(10, 0, &mut out), Some(2));

        assert_eq!(
            backend.access_touch.shared.pending.lock().object_ids,
            vec![10],
            "the read must only enqueue the touch"
        );
        assert_eq!(
            backend.index.access_order_object_ids().unwrap(),
            vec![10, 11]
        );
        backend.flush_access_touches(true, "test");
        assert_eq!(
            backend.index.access_order_object_ids().unwrap(),
            vec![11, 10]
        );
    }

    #[test]
    fn background_flusher_commits_access_touch_after_read() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x25; 16],
        })
        .unwrap();
        backend.put(10, b"ten", true).unwrap();
        backend.put(11, b"eleven", true).unwrap();
        let mut out = [0_u8; 2];
        assert_eq!(backend.read_into(10, 0, &mut out), Some(2));

        let deadline = Instant::now() + Duration::from_secs(10);
        while backend.index.access_order_object_ids().unwrap() != vec![11, 10] {
            assert!(
                Instant::now() < deadline,
                "background flusher did not commit the access touch"
            );
            std::thread::yield_now();
        }
    }

    #[test]
    fn local_backend_read_into_refreshes_access_order() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x23; 16],
        })
        .unwrap();
        backend.put(10, b"ten", true).unwrap();
        backend.put(11, b"eleven", true).unwrap();
        let mut out = [0_u8; 2];
        assert_eq!(backend.read_into(10, 0, &mut out), Some(2));
        assert_eq!(&out, b"te");
        drop(backend);

        let index = CacheIndex::open(&layout.redb_index_path).unwrap();
        assert_eq!(index.access_order_object_ids().unwrap(), vec![11, 10]);
    }

    #[test]
    fn local_payload_backend_persists_payload_objects_in_file_per_object_layout() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x33; 16],
        })
        .unwrap();
        backend.put(0xABCD, b"payload", false).unwrap();

        assert!(
            layout.payload_object_path(0xABCD).exists(),
            "local runtime must persist each payload object as an individual payload file"
        );
        let entry = backend.index.get_entry(0xABCD).unwrap().unwrap();
        assert_eq!(entry.origin, LocalPayloadOrigin::Local);
        assert_eq!(entry.upload_state, LocalPayloadUploadState::Pending);
        backend.sync_data().unwrap();
    }

    #[test]
    fn local_backend_reopens_with_existing_payload_file() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x44; 16],
        })
        .unwrap();
        backend.put(77, b"reopen-payload", false).unwrap();
        backend.sync_data().unwrap();
        drop(backend);

        let reopened = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x44; 16],
        })
        .unwrap();
        assert_eq!(reopened.get(77).unwrap().as_ref(), b"reopen-payload");
    }

    #[test]
    fn local_backend_open_reconciles_stale_index_entries() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x45; 16],
        })
        .unwrap();
        backend.put(501, b"stale-index", false).unwrap();
        backend.sync_data().unwrap();
        std::fs::remove_file(layout.payload_object_path(501)).unwrap();
        drop(backend);

        let index_before = CacheIndex::open(&layout.redb_index_path).unwrap();
        assert!(index_before.get_entry(501).unwrap().is_some());
        drop(index_before);

        let reopened = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x45; 16],
        })
        .unwrap();
        drop(reopened);

        let index_after = CacheIndex::open(&layout.redb_index_path).unwrap();
        assert!(index_after.get_entry(501).unwrap().is_none());
    }

    #[test]
    fn local_backend_open_removes_orphan_temp_files() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let staged_tmp_dir_file = layout.tmp_dir.join("pending").join("write.tmp");
        std::fs::create_dir_all(staged_tmp_dir_file.parent().unwrap()).unwrap();
        std::fs::write(&staged_tmp_dir_file, b"staged").unwrap();

        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x46; 16],
        })
        .unwrap();
        drop(backend);

        assert!(!staged_tmp_dir_file.exists());
    }

    #[test]
    fn failed_index_put_clears_intent_after_payload_rollback() {
        for sync_mode in [LocalPayloadSyncMode::Durable, LocalPayloadSyncMode::Fast] {
            let temp = studiofs_test_support::workspace_target_tempdir("test-");
            let layout = LocalPayloadLayout::from_cache_root(temp.path());
            create_v3_marker(&layout);
            let config = LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x76; 16],
            };
            let backend = LocalPayloadBackendRuntime::open_with_budget_and_sync_mode(
                config.clone(),
                None,
                sync_mode,
            )
            .unwrap();
            backend.put(1, b"kept", false).unwrap();
            for object_id in 10..13 {
                let before = backend
                    .payload_store
                    .sync_barrier_snapshot()
                    .per_put_dir_sync_calls;
                backend.fail_next_index_write_for_test();
                assert!(backend.put(object_id, b"failed", false).is_err());
                assert_eq!(
                    backend
                        .payload_store
                        .sync_barrier_snapshot()
                        .per_put_dir_sync_calls
                        - before,
                    if sync_mode == LocalPayloadSyncMode::Durable {
                        4
                    } else {
                        0
                    },
                    "Durable rollback must persist payload deletion before retiring the intent"
                );
                assert!(backend.index.get_entry(object_id).unwrap().is_none());
                assert!(!layout.payload_object_path(object_id).exists());
                assert!(
                    std::fs::read_dir(layout.tmp_dir.join(LOCAL_PAYLOAD_BATCH_INTENT_DIR))
                        .unwrap()
                        .next()
                        .is_none()
                );
            }
            drop(backend);
            let reopened =
                LocalPayloadBackendRuntime::open_with_budget_and_sync_mode(config, None, sync_mode)
                    .unwrap();
            assert_eq!(reopened.get_for_upload(1).unwrap().as_ref(), b"kept");
        }
    }

    #[test]
    fn failed_index_batch_clears_intent_after_payload_rollback() {
        for sync_mode in [LocalPayloadSyncMode::Durable, LocalPayloadSyncMode::Fast] {
            let temp = studiofs_test_support::workspace_target_tempdir("test-");
            let layout = LocalPayloadLayout::from_cache_root(temp.path());
            create_v3_marker(&layout);
            let config = LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x77; 16],
            };
            let backend = LocalPayloadBackendRuntime::open_with_budget_and_sync_mode(
                config.clone(),
                None,
                sync_mode,
            )
            .unwrap();
            backend.put(1, b"kept", false).unwrap();
            for first_id in [0x100, 0x200, 0x300] {
                let entries: Vec<_> = [first_id, first_id + 1]
                    .into_iter()
                    .map(|object_id| LocalPayloadPut {
                        object_id,
                        data: Bytes::from_static(b"failed"),
                        evictable: false,
                    })
                    .collect();
                let shard_count = entries
                    .iter()
                    .map(|entry| {
                        layout
                            .payload_object_path(entry.object_id)
                            .parent()
                            .unwrap()
                            .to_path_buf()
                    })
                    .collect::<HashSet<_>>()
                    .len() as u64;
                let before = backend
                    .payload_store
                    .sync_barrier_snapshot()
                    .per_put_dir_sync_calls;
                backend.fail_next_index_write_for_test();
                assert!(backend.put_batch(&entries).is_err());
                assert_eq!(
                    backend
                        .payload_store
                        .sync_barrier_snapshot()
                        .per_put_dir_sync_calls
                        - before,
                    if sync_mode == LocalPayloadSyncMode::Durable {
                        2 + 2 * shard_count
                    } else {
                        0
                    },
                    "Durable batch rollback must persist deletion in every payload shard"
                );
                for entry in &entries {
                    assert!(backend.index.get_entry(entry.object_id).unwrap().is_none());
                    assert!(!layout.payload_object_path(entry.object_id).exists());
                }
                assert!(
                    std::fs::read_dir(layout.tmp_dir.join(LOCAL_PAYLOAD_BATCH_INTENT_DIR))
                        .unwrap()
                        .next()
                        .is_none(),
                    "failed batch left a stale intent"
                );
            }
            drop(backend);
            let reopened =
                LocalPayloadBackendRuntime::open_with_budget_and_sync_mode(config, None, sync_mode)
                    .unwrap();
            assert_eq!(reopened.get_for_upload(1).unwrap().as_ref(), b"kept");
        }
    }

    #[test]
    fn failed_repeat_put_preserves_indexed_pending_payload() {
        for sync_mode in [LocalPayloadSyncMode::Durable, LocalPayloadSyncMode::Fast] {
            for batch in [false, true] {
                let temp = studiofs_test_support::workspace_target_tempdir("test-");
                let layout = LocalPayloadLayout::from_cache_root(temp.path());
                create_v3_marker(&layout);
                let backend = LocalPayloadBackendRuntime::open_with_budget_and_sync_mode(
                    LocalPayloadBackendConfig {
                        cache_root: temp.path().to_path_buf(),
                        volume_uuid: [0x78; 16],
                    },
                    None,
                    sync_mode,
                )
                .unwrap();
                backend.put(1, b"pending", false).unwrap();
                let original = backend.index.get_entry(1).unwrap().unwrap();
                backend.fail_next_index_write_for_test();
                let result = if batch {
                    backend.put_batch(&[
                        LocalPayloadPut {
                            object_id: 1,
                            data: Bytes::from_static(b"pending"),
                            evictable: false,
                        },
                        LocalPayloadPut {
                            object_id: 2,
                            data: Bytes::from_static(b"new"),
                            evictable: false,
                        },
                    ])
                } else {
                    backend.put(1, b"pending", false)
                };
                assert!(result.is_err());
                assert_eq!(backend.get_for_upload(1).unwrap().as_ref(), b"pending");
                assert!(backend.index.get_entry(1).unwrap().unwrap() == original);
                if batch {
                    assert!(!layout.payload_object_path(2).exists());
                }
            }
        }
    }

    #[test]
    fn bulk_removal_releases_mutation_stripes_for_concurrent_puts() {
        use std::sync::Arc;
        use std::sync::mpsc::sync_channel;

        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);
        let backend = Arc::new(
            LocalPayloadBackendRuntime::open_with_budget_and_sync_mode(
                LocalPayloadBackendConfig {
                    cache_root: temp.path().to_path_buf(),
                    volume_uuid: [0x7c; 16],
                },
                None,
                LocalPayloadSyncMode::Fast,
            )
            .unwrap(),
        );
        // Every stripe is covered, as when a multi-gigabyte file is deleted.
        let removed_ids = (0..(PAYLOAD_MUTATION_STRIPES * 2) as u64).collect::<Vec<_>>();
        let puts = removed_ids
            .iter()
            .map(|&object_id| LocalPayloadPut {
                object_id,
                data: Bytes::from_static(b"old"),
                evictable: false,
            })
            .collect::<Vec<_>>();
        backend.put_batch(&puts).unwrap();

        let (removed_tx, removed_rx) = sync_channel(1);
        let (resume_tx, resume_rx) = sync_channel(1);
        *backend.pause_after_removal_chunk.lock() = Some((removed_tx, resume_rx));
        let remover = {
            let backend = Arc::clone(&backend);
            let removed_ids = removed_ids.clone();
            std::thread::spawn(move || backend.remove_batch(&removed_ids))
        };
        removed_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("bulk removal must release its stripes between bounded chunks");
        assert!(
            backend
                .index
                .get_entry(*removed_ids.last().unwrap())
                .unwrap()
                .is_some(),
            "the pause must happen before the bulk removal finishes"
        );

        // A new payload whose stripe belongs to a not-yet-removed chunk.
        let new_id = (PAYLOAD_MUTATION_STRIPES * 4 - 1) as u64;
        let (put_tx, put_rx) = sync_channel(1);
        let writer = {
            let backend = Arc::clone(&backend);
            std::thread::spawn(move || {
                let _ = put_tx.send(backend.put_batch(&[LocalPayloadPut {
                    object_id: new_id,
                    data: Bytes::from_static(b"new"),
                    evictable: false,
                }]));
            })
        };
        let put_result = put_rx.recv_timeout(Duration::from_secs(5));
        let _ = resume_tx.send(());
        put_result
            .expect("materialization put must not wait for the whole bulk removal")
            .unwrap();
        writer.join().expect("writer thread panicked");
        remover
            .join()
            .expect("remover thread panicked")
            .expect("bulk removal succeeds");

        for &object_id in &removed_ids {
            assert!(backend.index.get_entry(object_id).unwrap().is_none());
            assert!(!layout.payload_object_path(object_id).exists());
        }
        assert_eq!(backend.get_for_upload(new_id).unwrap().as_ref(), b"new");
    }

    #[test]
    fn concurrent_same_id_put_rollback_keeps_indexed_payload() {
        use std::sync::Arc;
        use std::sync::mpsc::sync_channel;

        for first_is_batch in [false, true] {
            for second_is_batch in [false, true] {
                let temp = studiofs_test_support::workspace_target_tempdir("test-");
                let layout = LocalPayloadLayout::from_cache_root(temp.path());
                create_v3_marker(&layout);
                let backend = Arc::new(
                    LocalPayloadBackendRuntime::open_with_budget_and_sync_mode(
                        LocalPayloadBackendConfig {
                            cache_root: temp.path().to_path_buf(),
                            volume_uuid: [0x79; 16],
                        },
                        None,
                        LocalPayloadSyncMode::Fast,
                    )
                    .unwrap(),
                );
                let (checked_tx, checked_rx) = sync_channel(1);
                let (resume_tx, resume_rx) = sync_channel(1);
                *backend.rollback_after_absence.lock() = Some((checked_tx, resume_rx));
                backend.fail_next_index_write_for_test();

                let first_backend = Arc::clone(&backend);
                let first = std::thread::spawn(move || {
                    if first_is_batch {
                        first_backend.put_batch(&[
                            LocalPayloadPut {
                                object_id: 1,
                                data: Bytes::from_static(b"same"),
                                evictable: false,
                            },
                            LocalPayloadPut {
                                object_id: 2,
                                data: Bytes::from_static(b"rolled back"),
                                evictable: false,
                            },
                        ])
                    } else {
                        first_backend.put(1, b"same", false)
                    }
                });
                checked_rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("first put did not reach rollback after its absent-index check");

                let (gate_probe_tx, gate_probe_rx) = sync_channel(1);
                *backend.payload_gate_probe.lock() = Some(gate_probe_tx);
                let (second_done_tx, second_done_rx) = sync_channel(1);
                let second_backend = Arc::clone(&backend);
                let second = std::thread::spawn(move || {
                    let result = if second_is_batch {
                        second_backend.put_batch(&[LocalPayloadPut {
                            object_id: 1,
                            data: Bytes::from_static(b"same"),
                            evictable: false,
                        }])
                    } else {
                        second_backend.put(1, b"same", false)
                    };
                    let _ = second_done_tx.send(result);
                });
                let first_holds_gate = gate_probe_rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("second put did not attempt its mutation gate");
                let _ = resume_tx.send(());
                assert!(first.join().expect("first put thread panicked").is_err());
                let second_result = second_done_rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("second put did not finish after rollback");
                second.join().expect("second put thread panicked");
                assert!(
                    first_holds_gate,
                    "conflicting put must encounter the rollback gate"
                );
                assert!(second_result.is_ok());

                assert_eq!(backend.get_for_upload(1).unwrap().as_ref(), b"same");
                assert!(backend.index.get_entry(1).unwrap().is_some());
                assert!(layout.payload_object_path(1).exists());
                drop(backend);
            }
        }
    }

    #[test]
    fn directory_barrier_failure_retains_indexed_payload_and_intent() {
        for batch in [false, true] {
            let temp = studiofs_test_support::workspace_target_tempdir("test-");
            let layout = LocalPayloadLayout::from_cache_root(temp.path());
            create_v3_marker(&layout);
            let config = LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x7a; 16],
            };
            let backend = LocalPayloadBackendRuntime::open_with_budget_and_sync_mode(
                config.clone(),
                None,
                LocalPayloadSyncMode::Durable,
            )
            .unwrap();
            backend.put(1, b"pending", false).unwrap();
            backend
                .payload_store
                .fail_next_directory_sync_for_test(&layout.tmp_dir);

            let error = if batch {
                backend.put_batch(&[
                    LocalPayloadPut {
                        object_id: 1,
                        data: Bytes::from_static(b"pending"),
                        evictable: false,
                    },
                    LocalPayloadPut {
                        object_id: 2,
                        data: Bytes::from_static(b"new"),
                        evictable: false,
                    },
                ])
            } else {
                backend.put(1, b"pending", false)
            }
            .expect_err("injected directory barrier must fail the retry");
            assert!(matches!(
                error,
                LocalPayloadBackendError::Io(ref source)
                    if source.kind() == io::ErrorKind::PermissionDenied
            ));
            assert!(backend.index.get_entry(1).unwrap().is_some());
            assert!(layout.payload_object_path(1).exists());
            assert!(
                std::fs::read_dir(layout.tmp_dir.join(LOCAL_PAYLOAD_BATCH_INTENT_DIR))
                    .unwrap()
                    .next()
                    .is_some(),
                "directory barrier failure must retain the recovery intent"
            );
            drop(backend);

            let reopened = LocalPayloadBackendRuntime::open_with_reconcile_mode(
                config,
                None,
                LocalPayloadSyncMode::Durable,
                LocalPayloadWriteMode::Buffered,
                LocalPayloadStartupReconcileMode::Lightweight,
            )
            .unwrap();
            assert_eq!(reopened.get_for_upload(1).unwrap().as_ref(), b"pending");
            assert!(reopened.index.get_entry(1).unwrap().is_some());
            assert!(!layout.payload_object_path(2).exists());
            assert!(
                std::fs::read_dir(layout.tmp_dir.join(LOCAL_PAYLOAD_BATCH_INTENT_DIR))
                    .unwrap()
                    .next()
                    .is_none()
            );
        }
    }

    #[test]
    fn payload_mutation_batch_gates_are_unique_and_allow_other_stripes() {
        use std::sync::Arc;
        use std::sync::mpsc::sync_channel;

        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);
        let backend = Arc::new(
            LocalPayloadBackendRuntime::open_with_budget_and_sync_mode(
                LocalPayloadBackendConfig {
                    cache_root: temp.path().to_path_buf(),
                    volume_uuid: [0x7b; 16],
                },
                None,
                LocalPayloadSyncMode::Fast,
            )
            .unwrap(),
        );

        let batch_gates = backend.lock_payload_mutations(&[2, 1, 2]);
        assert_eq!(
            batch_gates.len(),
            2,
            "duplicate stripe locks are deduplicated"
        );
        let (done_tx, done_rx) = sync_channel(1);
        let other_backend = Arc::clone(&backend);
        let unrelated = std::thread::spawn(move || {
            let result = other_backend.put(3, b"independent", false);
            let _ = done_tx.send(result);
        });
        assert!(
            done_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("unrelated stripe was blocked by another object's gates")
                .is_ok()
        );
        unrelated.join().expect("unrelated put thread panicked");
        drop(batch_gates);
        assert_eq!(backend.get_for_upload(3).unwrap().as_ref(), b"independent");
    }

    #[test]
    fn single_put_crash_recovery_is_lightweight_and_repeatable() {
        for sync_mode in [LocalPayloadSyncMode::Durable, LocalPayloadSyncMode::Fast] {
            let temp = studiofs_test_support::workspace_target_tempdir("test-");
            let layout = LocalPayloadLayout::from_cache_root(temp.path());
            create_v3_marker(&layout);
            let config = LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x75; 16],
            };
            let mut backend = LocalPayloadBackendRuntime::open_with_reconcile_mode(
                config.clone(),
                None,
                sync_mode,
                LocalPayloadWriteMode::Buffered,
                LocalPayloadStartupReconcileMode::Lightweight,
            )
            .unwrap();
            backend.put(1, b"indexed", true).unwrap();
            backend.put(2, b"pending", false).unwrap();

            // Historical untracked files still require Full mode; no new global sweep.
            backend.payload_store.put(99, b"historical-orphan").unwrap();
            for object_id in 100..103 {
                backend
                    .stop_next_put_before_index
                    .store(true, Ordering::Relaxed);
                let error = backend
                    .put(object_id, b"interrupted", object_id % 2 == 0)
                    .unwrap_err();
                assert!(matches!(
                    error,
                    LocalPayloadBackendError::Io(ref source)
                        if source.kind() == io::ErrorKind::Interrupted
                ));
                assert_eq!(
                    std::fs::read(layout.payload_object_path(object_id)).unwrap(),
                    b"interrupted"
                );
                assert!(backend.index.get_entry(object_id).unwrap().is_none());
                drop(backend);

                backend = LocalPayloadBackendRuntime::open_with_reconcile_mode(
                    config.clone(),
                    None,
                    sync_mode,
                    LocalPayloadWriteMode::Buffered,
                    LocalPayloadStartupReconcileMode::Lightweight,
                )
                .unwrap();
                for orphan_id in 100..=object_id {
                    assert!(
                        !layout.payload_object_path(orphan_id).exists(),
                        "unindexed payload {orphan_id} survived {sync_mode:?} restart"
                    );
                }
                assert_eq!(backend.get(1).unwrap().as_ref(), b"indexed");
                assert_eq!(backend.get_for_upload(2).unwrap().as_ref(), b"pending");
                assert_eq!(backend.dirty_object_ids(), vec![2]);
                assert_eq!(backend.index.stats().unwrap().current_bytes, 14);
                assert_eq!(
                    std::fs::read(layout.payload_object_path(99)).unwrap(),
                    b"historical-orphan"
                );
                let intent_dir = layout.tmp_dir.join(LOCAL_PAYLOAD_BATCH_INTENT_DIR);
                if intent_dir.exists() {
                    assert!(std::fs::read_dir(intent_dir).unwrap().next().is_none());
                }
            }
        }
    }

    #[test]
    fn local_backend_failed_upload_requeues_without_losing_payload_bytes() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x55; 16],
        })
        .unwrap();
        backend.put(1, b"one", false).unwrap();
        backend.put(2, b"two", false).unwrap();

        assert_eq!(backend.dirty_object_ids(), vec![1, 2]);
        backend.mark_uploading(1).unwrap();
        assert_eq!(
            backend.lifecycle_state(1),
            LocalPayloadLifecycleState::Uploading
        );
        backend.mark_upload_failed(1).unwrap();

        assert_eq!(
            backend.lifecycle_state(1),
            LocalPayloadLifecycleState::Dirty
        );
        assert_eq!(
            backend.get_for_upload(1).unwrap().as_ref(),
            b"one",
            "failed upload must keep payload bytes for replay"
        );
        assert_eq!(
            backend.dirty_object_ids(),
            vec![2, 1],
            "failed uploads should be requeued to the back of dirty order"
        );
    }

    #[test]
    fn local_backend_index_transition_failure_survives_reopen_and_replay() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);
        let config = LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x56; 16],
        };

        let backend = LocalPayloadBackendRuntime::open(config.clone()).unwrap();
        backend.put(1, b"one", false).unwrap();
        backend.mark_uploading(1).unwrap();
        backend.sync_data().unwrap();
        backend.fail_next_index_write_for_test();
        assert!(backend.mark_uploaded(1).is_err());
        drop(backend);

        let backend = LocalPayloadBackendRuntime::open(config.clone()).unwrap();
        assert_eq!(
            backend.lifecycle_state(1),
            LocalPayloadLifecycleState::Uploading
        );
        backend.mark_upload_failed(1).unwrap();
        drop(backend);

        let reopened = LocalPayloadBackendRuntime::open(config).unwrap();
        assert_eq!(
            reopened.lifecycle_state(1),
            LocalPayloadLifecycleState::Dirty
        );
        assert_eq!(reopened.get_for_upload(1).unwrap().as_ref(), b"one");
    }

    #[test]
    fn local_backend_prunes_missing_payload_entries_from_dirty_replay() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x66; 16],
        })
        .unwrap();
        backend.put(10, b"ten", false).unwrap();
        backend.put(11, b"eleven", false).unwrap();
        std::fs::remove_file(layout.payload_object_path(10)).unwrap();

        assert_eq!(
            backend.dirty_object_ids(),
            vec![11],
            "dirty replay should skip and prune index entries whose payload vanished"
        );
        assert_eq!(
            backend.lifecycle_state(10),
            LocalPayloadLifecycleState::Missing
        );
        assert!(!backend.contains(10));
    }

    #[test]
    fn local_backend_object_stats_do_not_prune_missing_payload_entries() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x67; 16],
        })
        .unwrap();
        backend.put(10, b"ten", false).unwrap();
        backend.sync_data().unwrap();
        std::fs::remove_file(layout.payload_object_path(10)).unwrap();

        assert!(
            backend.object_stats(10).is_some(),
            "observational object_stats should use index state without probing payload files"
        );
        drop(backend);

        let index = CacheIndex::open(&layout.redb_index_path).unwrap();
        assert!(
            index.get_entry(10).unwrap().is_some(),
            "object_stats must not prune stale index state during diagnostics reads"
        );
    }

    #[test]
    fn local_backend_enforces_budget_with_deterministic_eviction_order() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open_with_budget(
            LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x71; 16],
            },
            Some(64),
        )
        .unwrap();
        backend.put(1, &[1_u8; 32], true).unwrap();
        backend.put(2, &[2_u8; 32], true).unwrap();
        backend.index.fail_next_read_for_test();
        let error = backend
            .evict_to_target_bytes(32, "test_read_failure")
            .expect_err("index revalidation failures must propagate out of eviction");
        assert!(matches!(error, LocalPayloadBackendError::Other(ref source)
            if source.downcast_ref::<CacheIndexError>().is_some()));
        assert_eq!(backend.index.stats().unwrap().current_bytes, 64);
        assert!(backend.contains(1));
        assert!(backend.contains(2));
        backend.put(3, &[3_u8; 32], true).unwrap();

        let stats = backend.index.stats().unwrap();
        assert_eq!(stats.current_bytes, 64);
        assert!(
            !backend.contains(1),
            "oldest uploaded payload object should be reclaimed first"
        );
        assert!(backend.contains(2));
        assert!(backend.contains(3));
    }

    fn small_budget_backend(root: &std::path::Path) -> LocalPayloadBackendRuntime {
        create_v3_marker(&LocalPayloadLayout::from_cache_root(root));
        let backend = LocalPayloadBackendRuntime::open_with_budget(
            LocalPayloadBackendConfig {
                cache_root: root.to_path_buf(),
                volume_uuid: [0x72; 16],
            },
            Some(32),
        )
        .unwrap();
        *backend.low_space_wait_timeout.lock() = Duration::ZERO;
        backend
    }

    fn writer_pair(first: u64) -> [LocalPayloadPut; 2] {
        [first, first + 1].map(|object_id| LocalPayloadPut {
            object_id,
            data: Bytes::from_static(&[1; 12]),
            evictable: false,
        })
    }

    #[test]
    fn writer_batch_preserves_index_keys() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let backend = small_budget_backend(temp.path());
        let ids = backend.put_writer_batch(&writer_pair(41)).unwrap();
        assert_eq!(ids, [41, 42]);
        for id in ids {
            let row = backend.index.get_entry(id).unwrap().unwrap();
            let path = backend.layout.payload_object_relative_path(id);
            assert_eq!(row.payload_key, path.to_string_lossy().as_bytes());
            assert_eq!(row.payload_len, 12);
        }
    }

    fn overlap_budget_writers(first_is_single: bool) {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let backend = small_budget_backend(temp.path());
        let gate = backend.lock_payload_mutations(&[1]);
        let (probe, admitted) = std::sync::mpsc::sync_channel(1);
        *backend.payload_gate_probe.lock() = Some(probe);
        let result = std::thread::scope(|scope| {
            let first = scope.spawn(|| {
                if first_is_single {
                    backend.put(1, &[1; 24], false)
                } else {
                    backend.put_batch(&writer_pair(1))
                }
            });
            assert!(admitted.recv_timeout(Duration::from_secs(5)).unwrap());
            let (tx, rx) = std::sync::mpsc::channel();
            let runtime = &backend;
            scope.spawn(move || tx.send(runtime.put_batch(&writer_pair(3))).unwrap());
            let result = rx.recv_timeout(Duration::from_secs(5));
            drop(gate);
            first.join().unwrap().unwrap();
            result.unwrap()
        });
        assert_eq!(backend.index.stats().unwrap().budgeted_bytes(), 24);
        assert!(backend.contains(1));
        assert!(!backend.contains(3));
        assert!(!backend.contains(4));
        assert!(matches!(
            result,
            Err(LocalPayloadBackendError::CapacityExhausted {
                needed: 24,
                free: 8
            })
        ));
    }

    #[test]
    fn batch_budget_reserves_across_overlapping_batches() {
        overlap_budget_writers(false);
    }

    #[test]
    fn batch_budget_shares_reservations_with_single_put() {
        overlap_budget_writers(true);
    }

    #[test]
    fn batch_budget_refreshes_committed_bytes_when_another_put_finishes() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let backend = small_budget_backend(temp.path());
        let mut batch = backend.put_reservation();
        assert!(batch.admit(8, None).unwrap());
        backend.put(1, &[1; 24], false).unwrap();
        assert!(backend.contains(1));
        assert!(!batch.admit(8, Some(2)).unwrap());
        drop(batch);
        backend.put(3, &[3; 8], false).unwrap();
        assert_eq!(backend.index.stats().unwrap().budgeted_bytes(), 32);
    }

    #[test]
    fn batch_budget_releases_failed_index_writes() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let backend = small_budget_backend(temp.path());
        backend.fail_next_index_write_for_test();
        assert!(backend.put_batch(&writer_pair(1)).is_err());
        backend.fail_next_index_write_for_test();
        assert!(backend.put(3, &[1; 24], false).is_err());
        backend.put_batch(&writer_pair(4)).unwrap();
        assert!(backend.contains(4));
        assert!(backend.contains(5));
        assert_eq!(backend.index.stats().unwrap().budgeted_bytes(), 24);
    }

    #[test]
    fn batch_budget_stage_retry_charges_only_new_writer_outputs() {
        let temp = studiofs_test_support::workspace_target_tempdir("stage-budget-");
        let backend = small_budget_backend(temp.path());
        let entries = [1, 2, 3].map(|object_id| LocalPayloadPut {
            object_id,
            data: Bytes::from(vec![object_id as u8; 16]),
            evictable: false,
        });
        assert_eq!(backend.put_writer_batch(&entries[..1]).unwrap(), [1]);
        backend.pin(1);

        // The original slice plus one new slice fit the 32-byte budget exactly.
        assert_eq!(backend.put_writer_batch(&entries[..2]).unwrap(), [2]);
        assert!(backend.put_writer_batch(&entries[..2]).unwrap().is_empty());
        assert_eq!(backend.low_space_exhausted_wait_count(), 0);
        assert!(matches!(
            backend.put_writer_batch(&entries),
            Err(LocalPayloadBackendError::CapacityExhausted {
                needed: 16,
                free: 0
            })
        ));
        assert_eq!(backend.index.stats().unwrap().budgeted_bytes(), 32);
        assert_eq!(backend.budget_reservations.lock().bytes, 0);
        assert!(backend.is_runtime_pinned(1));
        for entry in &entries[..2] {
            assert_eq!(backend.get_for_upload(entry.object_id).unwrap(), entry.data);
            assert_eq!(
                backend.lifecycle_state(entry.object_id),
                LocalPayloadLifecycleState::Dirty
            );
        }
        assert!(!backend.contains(3));
        backend.unpin(1);
    }

    #[test]
    fn batch_budget_stage_retry_accounts_for_output_reclaimed_during_admission() {
        let temp = studiofs_test_support::workspace_target_tempdir("stage-reclaim-");
        let backend = small_budget_backend(temp.path());
        let entries = writer_pair(1);
        backend.put_writer_batch(&entries[..1]).unwrap();
        backend.mark_uploaded(1).unwrap();
        backend.put(3, &[3; 16], false).unwrap();

        // Reclaiming the uploaded slice makes room for just one of the two writes.
        assert!(matches!(
            backend.put_writer_batch(&entries),
            Err(LocalPayloadBackendError::CapacityExhausted { .. })
        ));
        assert!(!backend.contains(1));
        assert!(!backend.contains(2));
        assert_eq!(backend.get_for_upload(3).unwrap().as_ref(), &[3; 16]);
        assert_eq!(backend.index.stats().unwrap().budgeted_bytes(), 16);
        assert_eq!(backend.budget_reservations.lock().bytes, 0);
    }

    #[test]
    fn batch_budget_prioritizes_writer_over_earlier_download_under_pressure() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let backend = small_budget_backend(temp.path());
        backend.put(1, &[1; 16], false).unwrap();
        let entries = [2, 3].map(|object_id| LocalPayloadPut {
            object_id,
            data: Bytes::from_static(&[2; 16]),
            evictable: object_id == 2,
        });
        backend.put_batch(&entries).unwrap();
        assert!(backend.contains(1));
        assert!(backend.contains(3));
        assert!(!backend.contains(2));
        assert_eq!(backend.index.stats().unwrap().budgeted_bytes(), 32);
        assert_eq!(backend.low_space_exhausted_wait_count(), 0);
    }

    #[test]
    fn batch_budget_rejects_oversized_writer_batch_before_persisting_any_block() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);
        let backend = LocalPayloadBackendRuntime::open_with_budget(
            LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x72; 16],
            },
            Some(32),
        )
        .unwrap();
        backend.put(10, &[0xAA; 16], true).unwrap();
        backend.put(11, &[0xBB; 16], false).unwrap();
        backend.mark_uploading(11).unwrap();
        *backend.low_space_wait_timeout.lock() = Duration::ZERO;
        let entries = [1, 2, 3].map(|object_id| LocalPayloadPut {
            object_id,
            data: Bytes::from_static(&[1; 16]),
            evictable: false,
        });

        let error = backend.put_batch(&entries).unwrap_err();
        assert!(
            backend.contains(10),
            "an impossible batch evicted cached data"
        );
        assert!(backend.contains(11));
        assert_eq!(backend.low_space_exhausted_wait_count(), 0);
        assert!(matches!(
            error,
            LocalPayloadBackendError::CapacityExhausted {
                needed: 48,
                free: 0
            }
        ));
        for entry in entries {
            assert!(!backend.contains(entry.object_id));
            assert!(!layout.payload_object_path(entry.object_id).exists());
        }
        assert_eq!(backend.index.stats().unwrap().budgeted_bytes(), 32);
    }

    #[test]
    fn batch_budget_waits_for_upload_to_fit_the_whole_writer_batch() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);
        let backend = LocalPayloadBackendRuntime::open_with_budget(
            LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x73; 16],
            },
            Some(32),
        )
        .unwrap();
        backend.put(10, &[0xAA; 16], false).unwrap();
        backend.mark_uploading(10).unwrap();
        let entries = [1, 2].map(|object_id| LocalPayloadPut {
            object_id,
            data: Bytes::from_static(&[1; 16]),
            evictable: false,
        });
        let (tx, rx) = std::sync::mpsc::channel();
        *backend.low_space_wait_probe.lock() = Some(tx);
        *backend.low_space_wait_timeout.lock() = Duration::from_secs(5);
        std::thread::scope(|scope| {
            let writer = scope.spawn(|| backend.put_batch(&entries));
            rx.recv_timeout(Duration::from_secs(5)).unwrap();
            assert!(!backend.contains(1));
            backend.mark_uploaded(10).unwrap();
            writer.join().unwrap().unwrap();
        });
        assert!(!backend.contains(10));
        assert!(backend.contains(1));
        assert!(backend.contains(2));
        assert_eq!(backend.index.stats().unwrap().budgeted_bytes(), 32);
        assert_eq!(backend.low_space_progress_wait_count(), 1);
    }

    #[test]
    fn batch_budget_counts_pending_bytes_across_eviction_and_skipped_downloads() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);
        let backend = LocalPayloadBackendRuntime::open_with_budget(
            LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x72; 16],
            },
            Some(32),
        )
        .unwrap();
        backend.put(1, &[1; 16], true).unwrap();
        let entries = [2, 4, 3, 5].map(|object_id| LocalPayloadPut {
            object_id,
            data: Bytes::from_static(&[2; 16]),
            evictable: object_id >= 4,
        });

        backend.put_batch(&entries).unwrap();
        assert!(!backend.contains(1));
        assert!(backend.contains(2));
        assert!(backend.contains(3));
        assert!(!backend.contains(4));
        assert!(!backend.contains(5));
        assert_eq!(backend.index.stats().unwrap().budgeted_bytes(), 32);
    }

    #[test]
    fn local_backend_returns_capacity_exhausted_for_non_evictable_pressure() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open_with_budget(
            LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x72; 16],
            },
            Some(32),
        )
        .unwrap();
        backend.put(10, &[0xAA; 32], false).unwrap();
        let err = backend.put(11, &[0xBB; 16], false).unwrap_err();
        assert!(matches!(
            err,
            LocalPayloadBackendError::CapacityExhausted { .. }
        ));
        assert_eq!(
            backend.lifecycle_state(11),
            LocalPayloadLifecycleState::Missing
        );
    }

    #[test]
    fn local_backend_retry_low_space_reclaims_when_pending_upload_already_finished() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open_with_budget(
            LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x7C; 16],
            },
            Some(32),
        )
        .unwrap();
        backend.put(10, &[0xAA; 32], false).unwrap();
        backend.mark_uploading(10).unwrap();

        let current_after_evict = backend.index.stats().unwrap().current_bytes;
        let target_bytes = backend
            .budget_governor
            .target_before_insert(current_after_evict, 16)
            .expect("budget pressure should require eviction before insert");

        backend.mark_uploaded(10).unwrap();

        let current_after_retry = backend
            .retry_non_evictable_put_after_upload_drain(target_bytes, 16, current_after_evict)
            .unwrap();

        assert!(
            current_after_retry <= target_bytes,
            "retry should run one more eviction pass after the pending upload becomes evictable"
        );
        assert!(
            !backend.contains(10),
            "the uploaded payload object should be reclaimed once it becomes evictable"
        );
    }

    #[test]
    fn local_backend_retry_reclaims_completed_upload_while_other_dirty_objects_remain() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open_with_budget(
            LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x87; 16],
            },
            Some(64),
        )
        .unwrap();
        backend.put(10, &[0xAA; 32], false).unwrap();
        backend.put(11, &[0xBB; 32], false).unwrap();
        backend.mark_uploading(10).unwrap();
        backend.mark_uploading(11).unwrap();

        let current_after_evict = backend.index.stats().unwrap().current_bytes;
        let target_bytes = backend
            .budget_governor
            .target_before_insert(current_after_evict, 32)
            .expect("budget pressure should require eviction before insert");

        backend.mark_uploaded(10).unwrap();

        let current_after_retry = backend
            .retry_non_evictable_put_after_upload_drain(target_bytes, 32, current_after_evict)
            .unwrap();

        assert!(
            current_after_retry <= target_bytes,
            "retry should reclaim already-completed uploads even when other dirty objects remain"
        );
        assert!(
            !backend.contains(10),
            "the completed upload should be reclaimed by the retry eviction pass"
        );
        assert!(backend.contains(11));
    }

    #[test]
    fn low_space_retry_exits_immediately_when_no_dirty_objects_remain() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open_with_budget(
            LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x83; 16],
            },
            Some(32),
        )
        .unwrap();
        backend.put(10, &[0xAA; 32], false).unwrap();
        backend.mark_uploading(10).unwrap();
        backend.mark_uploaded(10).unwrap();

        let current_after_evict = backend.index.stats().unwrap().current_bytes;
        let target_bytes = backend
            .budget_governor
            .target_before_insert(current_after_evict, 16)
            .expect("budget pressure should require eviction before insert");
        let current_after_retry = backend
            .retry_non_evictable_put_after_upload_drain(target_bytes, 16, current_after_evict)
            .unwrap();

        assert!(current_after_retry <= target_bytes);
        assert_eq!(
            backend.low_space_progress_wait_count(),
            0,
            "no-dirty retry path should not record a progress-driven wait"
        );
    }

    #[test]
    fn low_space_retry_extends_while_upload_drain_makes_progress() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open_with_budget(
            LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x84; 16],
            },
            Some(64),
        )
        .unwrap();
        backend.put(10, &[0xAA; 32], false).unwrap();
        backend.put(11, &[0xBB; 32], false).unwrap();
        backend.mark_uploading(10).unwrap();
        backend.mark_uploading(11).unwrap();
        backend.mark_uploaded(10).unwrap();

        let ready = std::sync::Arc::new(std::sync::Barrier::new(2));
        let wait_started = std::sync::Arc::new(std::sync::Barrier::new(2));
        backend
            .low_space_wait_started
            .lock()
            .replace(std::sync::Arc::clone(&wait_started));
        *backend.low_space_wait_timeout.lock() = Duration::from_secs(5);
        let backend = std::sync::Arc::new(backend);
        let background = std::sync::Arc::clone(&backend);
        let background_ready = std::sync::Arc::clone(&ready);
        let background_wait_started = std::sync::Arc::clone(&wait_started);
        let join = std::thread::spawn(move || {
            background_ready.wait();
            background_wait_started.wait();
            background.mark_uploaded(11).unwrap();
        });
        ready.wait();

        backend.put(12, &[0xCC; 48], false).unwrap();

        join.join().unwrap();
        assert_eq!(
            backend.lifecycle_state(12),
            LocalPayloadLifecycleState::Dirty
        );
        assert!(
            backend.low_space_progress_wait_count() <= 2,
            "coalesced upload completions should not require more progress waits than completed uploads"
        );
        assert!(
            backend.low_space_progress_wait_count() >= 1,
            "test should exercise the progress-driven retry path"
        );
    }

    #[test]
    fn low_space_retry_stops_promptly_without_upload_drain_progress() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open_with_budget(
            LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x85; 16],
            },
            Some(32),
        )
        .unwrap();
        backend.put(10, &[0xAA; 32], false).unwrap();
        backend.mark_uploading(10).unwrap();
        let err = backend.put(11, &[0xBB; 16], false).unwrap_err();

        assert!(matches!(
            err,
            LocalPayloadBackendError::CapacityExhausted { .. }
        ));
        assert_eq!(backend.low_space_progress_wait_count(), 0);
        assert_eq!(backend.low_space_exhausted_wait_count(), 1);
    }

    #[test]
    fn low_space_retry_has_bounded_progress_driven_waits() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = std::sync::Arc::new(
            LocalPayloadBackendRuntime::open_with_budget(
                LocalPayloadBackendConfig {
                    cache_root: temp.path().to_path_buf(),
                    volume_uuid: [0x86; 16],
                },
                Some(192),
            )
            .unwrap(),
        );
        for object_id in 10..20 {
            backend
                .put(object_id, &[object_id as u8; 16], false)
                .unwrap();
            backend.mark_uploading(object_id).unwrap();
        }

        let (wait_started_tx, wait_started_rx) = std::sync::mpsc::channel();
        *backend.low_space_wait_probe.lock() = Some(wait_started_tx);
        *backend.low_space_wait_timeout.lock() = Duration::from_secs(5);
        let background = std::sync::Arc::clone(&backend);
        let join = std::thread::spawn(move || {
            // Complete one upload per actual wait; keep enough dirty bytes to reject the put.
            for object_id in 10..10 + LOW_SPACE_UPLOAD_DRAIN_PROGRESS_RETRIES as u64 {
                wait_started_rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("put did not reach its next progress wait");
                background.mark_uploaded(object_id).unwrap();
            }
        });
        let result = backend.put(99, &[0xDD; 160], false);

        join.join().unwrap();
        assert!(matches!(
            result,
            Err(LocalPayloadBackendError::CapacityExhausted { .. })
        ));
        let wait_count = backend.low_space_progress_wait_count();
        assert_eq!(
            wait_count, LOW_SPACE_UPLOAD_DRAIN_PROGRESS_RETRIES as u64,
            "progress-driven retry loop should observe each completed upload up to the configured retry bound"
        );
        assert_eq!(backend.low_space_exhausted_wait_count(), 1);
    }

    #[test]
    fn wait_for_storage_state_change_ignores_spurious_wakeup_until_epoch_advances() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = std::sync::Arc::new(
            LocalPayloadBackendRuntime::open_with_budget(
                LocalPayloadBackendConfig {
                    cache_root: temp.path().to_path_buf(),
                    volume_uuid: [0x88; 16],
                },
                Some(64),
            )
            .unwrap(),
        );
        let wait_started = std::sync::Arc::new(std::sync::Barrier::new(2));
        backend
            .low_space_wait_started
            .lock()
            .replace(std::sync::Arc::clone(&wait_started));
        let observed_epoch = *backend.storage_state_epoch.lock();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let waiter_backend = std::sync::Arc::clone(&backend);
        let join = std::thread::spawn(move || {
            let changed = waiter_backend
                .wait_for_storage_state_change(observed_epoch, Duration::from_secs(5));
            done_tx.send(changed).unwrap();
        });

        wait_started.wait();
        {
            // Hold storage_state_epoch so notify_all runs only after the waiter
            // has entered wait_until and released the mutex.
            let _epoch = backend.storage_state_epoch.lock();
            assert_eq!(backend.storage_state_changed.notify_all(), 1);
        }
        assert!(matches!(
            done_rx.recv_timeout(Duration::from_millis(50)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ));

        backend.note_storage_state_change();
        assert_eq!(done_rx.recv_timeout(Duration::from_secs(5)), Ok(true));
        join.join().unwrap();
    }

    #[test]
    fn local_backend_background_pressure_reclaims_to_low_watermark() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open_with_budget(
            LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x73; 16],
            },
            Some(100),
        )
        .unwrap();
        backend.put(20, &[0x01; 30], true).unwrap();
        backend.put(21, &[0x02; 30], true).unwrap();
        backend.put(22, &[0x03; 30], true).unwrap();
        backend.put(23, &[0x04; 5], true).unwrap();
        assert_eq!(backend.index.stats().unwrap().current_bytes, 95);

        backend.run_budget_pressure_maintenance_for_test().unwrap();

        let stats = backend.index.stats().unwrap();
        assert!(
            stats.current_bytes <= 80,
            "maintenance should reclaim to low watermark when above high watermark"
        );
        assert!(
            !backend.contains(20),
            "oldest uploaded payload object should be reclaimed during pressure maintenance"
        );
        assert!(backend.contains(21));
    }

    #[test]
    fn local_runtime_pins_do_not_persist_across_reopen() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let config = LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x7A; 16],
        };
        let backend =
            LocalPayloadBackendRuntime::open_with_budget(config.clone(), Some(100)).unwrap();
        backend.put(20, &[0x01; 30], true).unwrap();
        backend.pin(20);
        assert!(
            !backend.is_evictable(20),
            "runtime pin must make an uploaded payload object non-evictable in-process"
        );
        assert_eq!(backend.storage_stats().evictable_bytes, 0);
        assert!(!backend.object_stats(20).unwrap().evictable);
        drop(backend);

        let reopened = LocalPayloadBackendRuntime::open_with_budget(config, Some(100)).unwrap();
        assert!(
            reopened.is_evictable(20),
            "runtime pin state must be cleared on reopen instead of persisting in redb"
        );
        assert_eq!(reopened.storage_stats().evictable_bytes, 30);
        assert!(reopened.object_stats(20).unwrap().evictable);

        // A failed reading is not an empty cache.
        reopened.index.fail_next_read_for_test();
        assert_eq!(reopened.try_storage_stats(), None);
        assert_eq!(reopened.try_storage_stats().unwrap().current_bytes, 30);
    }

    #[test]
    fn storage_stats_track_pinned_bytes_without_index_lookups() {
        let temp = studiofs_test_support::workspace_target_tempdir("stats-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);
        let backend = LocalPayloadBackendRuntime::open_with_budget(
            LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x91; 16],
            },
            None,
        )
        .unwrap();
        let dirty_ids = (100..164).collect::<Vec<u64>>();
        for &object_id in &dirty_ids {
            backend.put(object_id, &[0x01; 10], false).unwrap();
        }
        backend.put(20, &[0x02; 30], true).unwrap();
        backend.pin_batch(&dirty_ids);
        backend.pin(20);
        backend.pin(20);
        assert_eq!(backend.storage_stats().evictable_bytes, 0);

        let lookups_before = backend
            .index
            .lookup_read_transactions
            .load(Ordering::Relaxed);
        for _ in 0..3 {
            assert_eq!(backend.storage_stats().evictable_bytes, 0);
        }
        assert_eq!(
            backend
                .index
                .lookup_read_transactions
                .load(Ordering::Relaxed),
            lookups_before,
            "storage stats must not probe each pinned object"
        );

        backend.mark_uploading(100).unwrap();
        backend.mark_uploaded(100).unwrap();
        assert_eq!(
            backend.index.stats().unwrap().evictable_bytes,
            40,
            "the index itself counts both uploaded rows as evictable"
        );
        assert_eq!(backend.storage_stats().evictable_bytes, 0);

        backend.unpin(100);
        assert_eq!(backend.storage_stats().evictable_bytes, 10);
        backend.unpin(20);
        assert_eq!(backend.storage_stats().evictable_bytes, 10);
        backend.unpin(20);
        assert_eq!(backend.storage_stats().evictable_bytes, 40);

        backend.pin(20);
        backend.remove(20).unwrap();
        assert_eq!(backend.storage_stats().evictable_bytes, 10);
    }

    #[test]
    fn pin_after_selection_uses_next_candidate() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let backend = small_budget_backend(temp.path());
        for id in 1..=3 {
            backend.put(id, &[1; 8], true).unwrap();
        }
        *backend.before_eviction.lock() = Some(|backend| backend.pin(1));
        backend.put(4, &[4; 16], false).unwrap();
        assert_eq!(backend.get(4).unwrap().as_ref(), &[4; 16]);
        assert_eq!(backend.storage_stats().current_bytes, 32);
        assert!(backend.contains(1));
        assert!(!backend.contains(2));
        assert!(backend.contains(3));
    }

    #[test]
    fn rewrite_after_selection_protects_dirty_data_and_continues() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let backend = small_budget_backend(temp.path());
        for id in 1..=3 {
            backend.put(id, &[1; 8], true).unwrap();
        }
        *backend.before_eviction.lock() = Some(|backend| backend.put(1, &[2; 8], false).unwrap());
        assert_eq!(backend.evict_to_target_bytes_impl(16, "test").unwrap(), 16);
        assert_eq!(backend.get(1).unwrap().as_ref(), &[2; 8]);
        assert!(!backend.contains(2));
        assert!(backend.contains(3));
    }

    #[test]
    fn local_backend_eviction_tracks_skipped_non_evictable_scan_rows() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open_with_budget(
            LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x74; 16],
            },
            Some(96),
        )
        .unwrap();
        backend.put(30, &[0xAA; 32], false).unwrap();
        backend.put(31, &[0xBB; 32], true).unwrap();
        backend.put(32, &[0xCC; 32], true).unwrap();

        backend.run_budget_pressure_maintenance_for_test().unwrap();

        assert!(
            backend.contains(30),
            "pressure maintenance must keep local pending payload objects while reclaiming disposable cache"
        );
        assert!(
            !backend.contains(31),
            "the oldest disposable downloaded/uploaded payload object should be reclaimed first"
        );
        assert!(backend.contains(32));
        assert_eq!(
            backend
                .eviction_scan_skipped_non_evictable
                .load(Ordering::Relaxed),
            0
        );
        backend.pin(32);
        let before = backend
            .eviction_scan_skipped_non_evictable
            .load(Ordering::Relaxed);
        backend.evict_batch_internal(&[30, 32], false).unwrap();
        assert_eq!(
            backend
                .eviction_scan_skipped_non_evictable
                .load(Ordering::Relaxed),
            before + 2
        );
        assert!(backend.contains(30));
        assert!(backend.contains(32));
    }

    #[test]
    fn scratch_rows_do_not_increase_budget_eviction_scan_visits() {
        let temp = studiofs_test_support::workspace_target_tempdir("scratch-budget-visits-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open_with_budget_and_sync_mode(
            LocalPayloadBackendConfig {
                cache_root: temp.path().to_path_buf(),
                volume_uuid: [0x99; 16],
            },
            Some(96),
            LocalPayloadSyncMode::Fast,
        )
        .unwrap();

        let before_puts: Vec<_> = (1..=600)
            .map(|object_id| LocalPayloadPut {
                object_id,
                data: Bytes::from_static(b"scratch"),
                evictable: false,
            })
            .collect();
        backend.put_scratch_batch(&before_puts).unwrap();

        for object_id in 10_000..10_003 {
            backend
                .put(object_id, &[object_id as u8; 32], true)
                .unwrap();
        }

        let after_puts: Vec<_> = (20_000..20_600)
            .map(|object_id| LocalPayloadPut {
                object_id,
                data: Bytes::from_static(b"scratch"),
                evictable: false,
            })
            .collect();
        backend.put_scratch_batch(&after_puts).unwrap();

        assert_eq!(backend.get(1).unwrap().as_ref(), b"scratch");
        assert_eq!(backend.get(20_000).unwrap().as_ref(), b"scratch");
        backend.flush_access_touches(true, "test");

        let expected_scratch_bytes = 1_200 * 7;
        let initial_stats = backend.index.stats().unwrap();
        assert_eq!(initial_stats.scratch_bytes, expected_scratch_bytes);
        assert_eq!(initial_stats.budgeted_bytes(), 96);

        // Foreground admission (enforce_budget_before_put) visits only the 3 evictable rows.
        let visited_before = backend.eviction_scan_visited_rows();
        let skipped_before = backend
            .eviction_scan_skipped_non_evictable
            .load(Ordering::Relaxed);
        backend.put(10_003, &[0xDD; 32], true).unwrap();
        let visited_after = backend.eviction_scan_visited_rows();
        let skipped_after = backend
            .eviction_scan_skipped_non_evictable
            .load(Ordering::Relaxed);
        assert_eq!(visited_after - visited_before, 3);
        assert_eq!(skipped_after - skipped_before, 0);
        assert!(!backend.contains(10_000));
        assert!(backend.contains(10_001));
        assert!(backend.contains(10_002));
        assert!(backend.contains(10_003));
        let after_put_stats = backend.index.stats().unwrap();
        assert_eq!(after_put_stats.scratch_bytes, expected_scratch_bytes);
        assert_eq!(after_put_stats.budgeted_bytes(), 96);

        // Background budget maintenance (try_evict_to_target_bytes) visits only the 3 evictable rows.
        let visited_before = backend.eviction_scan_visited_rows();
        let skipped_before = backend
            .eviction_scan_skipped_non_evictable
            .load(Ordering::Relaxed);
        backend.run_budget_pressure_maintenance_for_test().unwrap();
        let visited_after = backend.eviction_scan_visited_rows();
        let skipped_after = backend
            .eviction_scan_skipped_non_evictable
            .load(Ordering::Relaxed);
        assert_eq!(visited_after - visited_before, 3);
        assert_eq!(skipped_after - skipped_before, 0);
        assert!(!backend.contains(10_001));
        let after_bg_stats = backend.index.stats().unwrap();
        assert!(after_bg_stats.budgeted_bytes() <= 76);
        assert_eq!(after_bg_stats.scratch_bytes, expected_scratch_bytes);

        // Explicit eviction to zero visits only the 2 remaining evictable rows.
        let visited_before = backend.eviction_scan_visited_rows();
        let skipped_before = backend
            .eviction_scan_skipped_non_evictable
            .load(Ordering::Relaxed);
        backend.evict_to_target_bytes(0, "test_drain").unwrap();
        let visited_after = backend.eviction_scan_visited_rows();
        let skipped_after = backend
            .eviction_scan_skipped_non_evictable
            .load(Ordering::Relaxed);
        assert_eq!(visited_after - visited_before, 2);
        assert_eq!(skipped_after - skipped_before, 0);
        let final_stats = backend.index.stats().unwrap();
        assert_eq!(final_stats.budgeted_bytes(), 0);
        assert_eq!(final_stats.scratch_bytes, expected_scratch_bytes);

        let remaining_ids = backend.object_ids();
        assert_eq!(remaining_ids.len(), 1_200);
        assert_eq!(backend.get(600).unwrap().as_ref(), b"scratch");
        assert_eq!(backend.get(20_599).unwrap().as_ref(), b"scratch");
    }

    #[test]
    fn dirty_validation_gate_allows_single_runner_per_interval() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        create_v3_marker(&layout);

        let backend = LocalPayloadBackendRuntime::open(LocalPayloadBackendConfig {
            cache_root: temp.path().to_path_buf(),
            volume_uuid: [0x77; 16],
        })
        .unwrap();

        let first = backend.begin_dirty_validation();
        assert!(first.is_some());
        assert!(
            backend.begin_dirty_validation().is_none(),
            "concurrent callers should not start another validation pass"
        );

        drop(first);
        assert!(
            !backend
                .dirty_validation_in_progress
                .load(std::sync::atomic::Ordering::Acquire),
            "validation guard drop should clear in-progress marker"
        );
        assert!(
            backend.begin_dirty_validation().is_none(),
            "interval throttle should prevent immediate re-validation"
        );
    }

    #[test]
    fn pending_access_touches_forget_many_prunes_in_single_pass() {
        let mut pending = PendingAccessTouches::new();
        pending.enqueue(1);
        pending.enqueue(2);
        pending.enqueue(3);
        pending.enqueue(4);

        pending.forget_many(&[2, 4, 99]);
        let drained = pending.take_all();
        assert_eq!(drained, vec![1, 3]);
    }

    #[test]
    fn pending_access_touches_failure_backoff_delays_retry() {
        let mut pending = PendingAccessTouches::new();
        pending.enqueue(42);
        let now = Instant::now();
        let drained = pending.take_ready_for_flush(true, now).unwrap();
        pending.requeue_after_failure(drained);

        let retry_at = pending.next_retry_at.expect("backoff is set");
        assert!(
            pending.take_ready_for_flush(false, now).is_none(),
            "retry should be deferred until backoff elapses"
        );
        assert!(
            pending.take_ready_for_flush(false, retry_at).is_some(),
            "retry should resume once backoff elapses"
        );
    }

    #[test]
    fn pending_access_touches_dedupes_duplicate_enqueue() {
        let mut pending = PendingAccessTouches::new();
        pending.enqueue(7);
        pending.enqueue(7);
        pending.enqueue(8);

        assert_eq!(pending.take_all(), vec![7, 8]);
    }
}
