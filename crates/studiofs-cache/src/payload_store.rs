//! File-per-object payload storage for the current local payload runtime.
//!
//! The runtime persists payloads directly under the UUID-scoped cache root.

use std::array;
use std::collections::HashSet;
use std::fmt::Write as _;
use std::fs::File;
use std::io;
use std::num::NonZeroUsize;
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
#[cfg(windows)]
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use bytes::Bytes;
use lru::LruCache;
use parking_lot::Mutex;
use tracing::{debug, warn};
use uuid::Uuid;

use super::layout::{
    LOCAL_PAYLOAD_BATCH_INTENT_DIR, LOCAL_PAYLOAD_BATCH_INTENT_FILE_EXTENSION, LocalPayloadLayout,
};
use super::platform;
use super::{LocalPayloadReadMode, LocalPayloadSyncMode, LocalPayloadWriteMode};

const TEMP_FILE_CREATE_ATTEMPTS: usize = 32;
const TEMP_FILE_SUFFIX: &str = ".tmp";
const READ_FD_CACHE_MAX_CAPACITY: usize = 2_048;
#[cfg(any(test, not(windows)))]
const READ_FD_CACHE_MIN_CAPACITY: usize = READ_FD_CACHE_SHARDS;
const READ_FD_CACHE_FAMILIES: usize = 2;
#[cfg(any(test, not(windows)))]
const READ_FD_CACHE_RESERVED_MIN: usize = 256;
const READ_FD_CACHE_SHARDS: usize = 16;
const READ_HINT_MIN_LEN: usize = 512 * 1024;
const FAST_BATCH_STAGING_MAX_CONCURRENCY: usize = 4;
/// Bounds idle unbuffered-read scratch memory to 4 x 8 MiB.
#[cfg(windows)]
const MAX_POOLED_UNBUFFERED_READ_BUFFERS: usize = 4;
/// Covers a 4 MiB block plus alignment slack; scratch buffers grow exactly.
#[cfg(windows)]
const MAX_RETAINED_UNBUFFERED_READ_BUFFER_BYTES: usize = 8 * 1024 * 1024;

// Process-local sequence for PID-prefixed names; create_new handles collisions.
static TEMP_FILE_SEQ: AtomicU64 = AtomicU64::new(0);
static BATCH_INTENT_SEQ: AtomicU64 = AtomicU64::new(0);

static PAYLOAD_READ_STAGE_SEQ: AtomicU64 = AtomicU64::new(0);
// Read once: this guards every hot payload read, even with diagnostics off.
static PAYLOAD_READ_STAGE_DIAGNOSTICS: LazyLock<bool> = LazyLock::new(|| {
    std::env::var_os("STUDIOFS_PAYLOAD_READ_STAGE_DIAGNOSTICS").as_deref()
        == Some(std::ffi::OsStr::new("1"))
});

fn payload_read_stage<T>(
    object_id: u64,
    stage: &str,
    operation: impl FnOnce() -> io::Result<T>,
) -> io::Result<T> {
    if !*PAYLOAD_READ_STAGE_DIAGNOSTICS {
        return operation();
    }
    payload_read_stage_to(object_id, stage, &mut io::stderr(), operation)
}

fn payload_read_stage_to<T>(
    object_id: u64,
    stage: &str,
    output: &mut impl io::Write,
    operation: impl FnOnce() -> io::Result<T>,
) -> io::Result<T> {
    let operation_id = PAYLOAD_READ_STAGE_SEQ.fetch_add(1, Ordering::Relaxed);
    let thread_id = std::thread::current().id();
    let unix_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis());
    // Flush before the call: asynchronous tracing cannot identify a stuck OS operation.
    let _ = writeln!(
        output,
        "payload_read_stage operation_id={operation_id} object_id={object_id} thread_id={thread_id:?} stage={stage} event=begin unix_ms={unix_ms}"
    );
    let _ = output.flush();
    let started = std::time::Instant::now();
    let result = operation();
    let elapsed_us = started.elapsed().as_micros();
    match &result {
        Ok(_) => {
            let _ = writeln!(
                output,
                "payload_read_stage operation_id={operation_id} object_id={object_id} thread_id={thread_id:?} stage={stage} event=end status=ok elapsed_us={elapsed_us}"
            );
        }
        Err(error) => {
            let _ = writeln!(
                output,
                "payload_read_stage operation_id={operation_id} object_id={object_id} thread_id={thread_id:?} stage={stage} event=end status=error elapsed_us={elapsed_us} error_kind={:?} os_error={:?}",
                error.kind(),
                error.raw_os_error()
            );
        }
    }
    let _ = output.flush();
    result
}

#[derive(Clone, Copy, Debug)]
/// A single payload entry for a batched [`FilePayloadStore::put_batch`] operation.
pub struct PayloadBatchEntry<'a> {
    /// Object id for the payload.
    pub object_id: u64,
    /// Payload bytes to persist.
    pub data: &'a [u8],
}

#[derive(Debug)]
#[must_use = "payload intents must be completed only after ownership is settled"]
/// A handle that retires the payload-side recovery intent for a write or removal.
pub struct PayloadBatchCommit {
    intent_path: PathBuf,
}

impl PayloadBatchCommit {
    /// Completes the payload-side intent by removing the staged intent marker.
    pub fn complete(self) {
        remove_batch_payload_intent(&self.intent_path);
    }
}

#[derive(Debug, thiserror::Error)]
/// Errors returned by [`FilePayloadStore`] operations.
pub enum FilePayloadStoreError {
    /// An underlying I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    /// Exhausted attempts to create a unique temp file for the payload write.
    #[error("failed to create a unique temp payload file for object_id={object_id} in '{dir}'")]
    TempFileCreateExhausted {
        /// The object id for which temp-file creation failed.
        object_id: u64,
        /// The directory where temp-file creation attempts were performed.
        dir: PathBuf,
    },
}

/// File-per-object payload store rooted under the current local payload runtime
/// layout.
#[derive(Debug, Clone)]
pub struct FilePayloadStore {
    layout: LocalPayloadLayout,
    sync_mode: LocalPayloadSyncMode,
    write_mode: LocalPayloadWriteMode,
    read_mode: LocalPayloadReadMode,
    shared: Arc<PayloadStoreSharedState>,
}

#[derive(Debug)]
struct PayloadStoreSharedState {
    read_handles: ReadHandleCache,
    buffered_read_fallback_handles: ReadHandleCache,
    #[cfg(windows)]
    /// Idle aligned read buffers; a reader owns its buffer while the OS read runs.
    unbuffered_read_scratch: Mutex<Vec<platform::UnbufferedReadBuffer>>,
    #[cfg(test)]
    pending_grouped_sync: PendingGroupedSync,
    #[cfg(test)]
    write_counters: PayloadWriteCounters,
    #[cfg(test)]
    read_counters: PayloadReadCounters,
    #[cfg(test)]
    fail_directory_sync: Mutex<Option<PathBuf>>,
    #[cfg(test)]
    fail_partial_write: Mutex<Option<u64>>,
    #[cfg(test)]
    reopen_before_remove: Mutex<Option<u64>>,
    #[cfg(test)]
    fail_remove: Mutex<Option<u64>>,
    #[cfg(test)]
    unbuffered_write_alignment_override: Mutex<Option<usize>>,
    barrier_counters: SyncBarrierCounters,
}

impl FilePayloadStore {
    /// Opens a payload store rooted at `layout` using durable sync mode and buffered writes.
    pub fn open(layout: LocalPayloadLayout) -> Result<Self, FilePayloadStoreError> {
        Self::open_with_sync_mode(layout, LocalPayloadSyncMode::Durable)
    }

    /// Opens a payload store rooted at `layout` using the provided sync mode and buffered writes.
    pub fn open_with_sync_mode(
        layout: LocalPayloadLayout,
        sync_mode: LocalPayloadSyncMode,
    ) -> Result<Self, FilePayloadStoreError> {
        Self::open_with_sync_and_write_mode(layout, sync_mode, LocalPayloadWriteMode::Buffered)
    }

    /// Opens a payload store rooted at `layout` using the provided sync and write modes.
    pub fn open_with_sync_and_write_mode(
        layout: LocalPayloadLayout,
        sync_mode: LocalPayloadSyncMode,
        write_mode: LocalPayloadWriteMode,
    ) -> Result<Self, FilePayloadStoreError> {
        Self::open_with_modes(
            layout,
            sync_mode,
            write_mode,
            LocalPayloadReadMode::default_for_mount_path(),
        )
    }

    fn open_with_modes(
        layout: LocalPayloadLayout,
        sync_mode: LocalPayloadSyncMode,
        write_mode: LocalPayloadWriteMode,
        read_mode: LocalPayloadReadMode,
    ) -> Result<Self, FilePayloadStoreError> {
        std::fs::create_dir_all(&layout.payload_objects_dir)?;
        std::fs::create_dir_all(&layout.tmp_dir)?;
        std::fs::create_dir_all(layout.tmp_dir.join(LOCAL_PAYLOAD_BATCH_INTENT_DIR))?;
        if matches!(sync_mode, LocalPayloadSyncMode::Durable) {
            // Persist the intent directory before any payload can be committed.
            platform::sync_directory(&layout.tmp_dir)?;
        }
        let read_fd_family_capacity = read_fd_cache_capacity();
        let total_read_fd_capacity = read_fd_family_capacity * READ_FD_CACHE_FAMILIES;
        debug!(
            total_read_fd_capacity,
            read_fd_family_capacity,
            "local payload runtime read descriptor cache capacity selected"
        );
        Ok(Self {
            layout,
            sync_mode,
            write_mode,
            read_mode,
            shared: Arc::new(PayloadStoreSharedState {
                read_handles: ReadHandleCache::new(read_fd_family_capacity),
                buffered_read_fallback_handles: ReadHandleCache::new(read_fd_family_capacity),
                #[cfg(windows)]
                unbuffered_read_scratch: Mutex::new(Vec::new()),
                #[cfg(test)]
                pending_grouped_sync: PendingGroupedSync::default(),
                #[cfg(test)]
                write_counters: PayloadWriteCounters::default(),
                #[cfg(test)]
                read_counters: PayloadReadCounters::default(),
                #[cfg(test)]
                fail_directory_sync: Mutex::new(None),
                #[cfg(test)]
                fail_partial_write: Mutex::new(None),
                #[cfg(test)]
                reopen_before_remove: Mutex::new(None),
                #[cfg(test)]
                fail_remove: Mutex::new(None),
                #[cfg(test)]
                unbuffered_write_alignment_override: Mutex::new(None),
                barrier_counters: SyncBarrierCounters::default(),
            }),
        })
    }

    /// Loads the full payload for `object_id` into memory.
    ///
    /// Returns `None` if the payload is missing or if an error occurs while reading it.
    pub fn get(&self, object_id: u64) -> Option<Bytes> {
        // F_NOCACHE allows ordinary pread buffers. Windows direct I/O requires alignment.
        let file =
            if !cfg!(target_os = "macos") && self.read_mode == LocalPayloadReadMode::Unbuffered {
                self.cached_buffered_read_fallback_handle(object_id)
            } else {
                self.cached_read_handle(object_id)
            }
            .ok()?;
        self.get_with_file(object_id, file.as_ref())
    }

    fn get_with_file(&self, object_id: u64, file: &File) -> Option<Bytes> {
        let metadata = match file.metadata() {
            Ok(metadata) => metadata,
            Err(error) => {
                warn!(
                    object_id,
                    path = %self.payload_object_path(object_id).display(),
                    error = ?error,
                    "local payload runtime payload get metadata failed"
                );
                return None;
            }
        };
        let len = match usize::try_from(metadata.len()) {
            Ok(len) => len,
            Err(_) => {
                warn!(
                    object_id,
                    path = %self.payload_object_path(object_id).display(),
                    payload_len = metadata.len(),
                    "local payload runtime payload get length exceeds addressable usize"
                );
                return None;
            }
        };
        let mut payload = vec![0_u8; len];
        if len > 0
            && let Err(error) = platform::pread_exact(file, &mut payload, 0)
        {
            warn!(
                object_id,
                path = %self.payload_object_path(object_id).display(),
                error = ?error,
                "local payload runtime payload get failed"
            );
            return None;
        }
        Some(Bytes::from(payload))
    }

    /// Reads up to `out.len()` bytes from the payload for `object_id` starting at `data_offset`.
    ///
    /// Returns `None` if the payload is missing or if an error occurs while reading it.
    pub fn read_into(&self, object_id: u64, data_offset: usize, out: &mut [u8]) -> Option<usize> {
        if out.is_empty() {
            return Some(0);
        }
        let start = u64::try_from(data_offset).ok()?;

        if self.read_mode == LocalPayloadReadMode::Unbuffered {
            #[cfg(windows)]
            if let Some(file) = self.cached_buffered_read_handle(object_id) {
                return self.read_into_buffered_handle(object_id, data_offset, start, out, &file);
            }
            if !platform::can_read_unbuffered_range(
                start,
                out.len(),
                platform::MINIMUM_UNBUFFERED_ALIGNMENT,
            ) {
                return self.read_into_buffered_fallback(object_id, data_offset, start, out);
            }
            let file = self.cached_read_handle(object_id).ok()?;
            #[cfg(windows)]
            if file.io_mode == PayloadFileIoMode::Buffered {
                return self.read_into_buffered_handle(object_id, data_offset, start, out, &file);
            }
            let Some(alignment) =
                payload_read_stage(object_id, "alignment", || Ok(file.unbuffered_alignment()))
                    .ok()
                    .flatten()
            else {
                return self.read_into_buffered_fallback(object_id, data_offset, start, out);
            };
            if !platform::can_read_unbuffered_range(start, out.len(), alignment) {
                return self.read_into_buffered_fallback(object_id, data_offset, start, out);
            }

            match self.try_read_into_unbuffered(object_id, file.as_ref(), alignment, start, out) {
                Ok(Some(read)) => return Some(read),
                Ok(None) => {
                    return self.read_into_buffered_fallback(object_id, data_offset, start, out);
                }
                Err(error) => {
                    warn!(
                        object_id,
                        data_offset,
                        path = %self.payload_object_path(object_id).display(),
                        error = ?error,
                        "local payload runtime payload unbuffered read_into failed"
                    );
                    return None;
                }
            }
        }
        let file = self.cached_read_handle(object_id).ok()?;
        if out.len() >= READ_HINT_MIN_LEN {
            let hint_len = u64::try_from(out.len()).unwrap_or(u64::MAX);
            if let Err(error) = platform::advise_will_need(file.as_ref(), start, hint_len) {
                warn!(
                    object_id,
                    data_offset,
                    path = %self.payload_object_path(object_id).display(),
                    error = ?error,
                    "local payload runtime payload read_into advise_will_need failed"
                );
            }
        }

        self.read_into_buffered_handle(object_id, data_offset, start, out, &file)
    }

    fn read_into_buffered_handle(
        &self,
        object_id: u64,
        data_offset: usize,
        start: u64,
        out: &mut [u8],
        file: &CachedReadHandle,
    ) -> Option<usize> {
        match payload_read_stage(object_id, "buffered_read", || {
            platform::pread(file, out, start)
        }) {
            Ok(read) => Some(read),
            Err(error) => {
                warn!(
                    object_id,
                    data_offset,
                    path = %self.payload_object_path(object_id).display(),
                    error = ?error,
                    "local payload runtime payload read_into failed"
                );
                None
            }
        }
    }

    /// Hints that the payload for `object_id` will be read soon.
    ///
    /// On supported platforms, this may warm OS caches to reduce subsequent read latency.
    /// Windows advice is a no-op and does not open or read the payload.
    pub fn advise_will_need(&self, object_id: u64) {
        if cfg!(windows) || self.read_mode == LocalPayloadReadMode::Unbuffered {
            return;
        }
        let Ok(file) = self.cached_read_handle(object_id) else {
            return;
        };
        let Ok(metadata) = file.metadata() else {
            return;
        };
        let len = metadata.len();
        if len == 0 {
            return;
        }
        if let Err(error) = platform::advise_will_need(file.as_ref(), 0, len) {
            warn!(
                object_id,
                path = %self.payload_object_path(object_id).display(),
                error = ?error,
                "local payload runtime payload advise_will_need failed"
            );
        }
    }

    /// Returns `true` if a payload exists for `object_id`.
    pub fn contains(&self, object_id: u64) -> bool {
        match self.payload_exists(object_id) {
            Ok(exists) => exists,
            Err(error) => {
                warn!(
                    object_id,
                    error = ?error,
                    "local payload runtime payload contains check failed"
                );
                false
            }
        }
    }

    /// Checks whether a payload exists for `object_id`.
    pub fn payload_exists(&self, object_id: u64) -> io::Result<bool> {
        self.payload_object_path(object_id).try_exists()
    }

    /// Includes dangling symlinks, which still require unlink during removal.
    pub(crate) fn payload_path_exists(&self, object_id: u64) -> io::Result<bool> {
        match std::fs::symlink_metadata(self.payload_object_path(object_id)) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Persists `data` as the payload for `object_id`.
    pub fn put(&self, object_id: u64, data: &[u8]) -> Result<(), FilePayloadStoreError> {
        self.put_with_intent(object_id, data)
            .map(PayloadBatchCommit::complete)
    }

    /// Keeps the payload intent until the caller commits the corresponding index row.
    pub(crate) fn put_with_intent(
        &self,
        object_id: u64,
        data: &[u8],
    ) -> Result<PayloadBatchCommit, FilePayloadStoreError> {
        let durable_sync = matches!(self.sync_mode, LocalPayloadSyncMode::Durable);
        let payload_path = self.payload_object_path(object_id);
        let payload_dir = payload_path.parent().ok_or_else(|| {
            io::Error::other(format!(
                "payload path has no parent directory: {}",
                payload_path.display()
            ))
        })?;
        std::fs::create_dir_all(payload_dir)?;

        let staged_file =
            self.write_temp_payload_file(&self.layout.tmp_dir, object_id, data, durable_sync)?;
        let mut staged = StagedBatchPayload {
            entry: PayloadBatchEntry { object_id, data },
            payload_path: payload_path.clone(),
            payload_dir: payload_dir.to_path_buf(),
            temp_path: staged_file.path,
            read_handle: staged_read_handle(staged_file.file, staged_file.io_mode, true),
        };
        let intent_path =
            self.write_batch_payload_intent(std::slice::from_ref(&staged), durable_sync)?;
        self.commit_staged_batch_payload(&mut staged, durable_sync)?;
        self.invalidate_cached_read_handle(object_id);
        self.install_staged_read_handle(object_id, staged.read_handle.take());
        if durable_sync {
            self.sync_directory_put_barrier(&self.layout.tmp_dir)?;
            self.sync_directory_put_barrier(payload_dir)?;
        }
        #[cfg(test)]
        if !durable_sync {
            self.record_grouped_sync_targets(object_id, payload_dir);
        }
        Ok(PayloadBatchCommit { intent_path })
    }

    /// Persists a batch of payloads and returns a commit handle for the payload-side intent.
    ///
    /// Call [`PayloadBatchCommit::complete`] after the corresponding index/metadata commit succeeds.
    pub fn put_batch(
        &self,
        entries: &[PayloadBatchEntry<'_>],
    ) -> Result<PayloadBatchCommit, FilePayloadStoreError> {
        self.put_batch_with_durability(entries, false)
    }

    pub(crate) fn put_batch_with_durability(
        &self,
        entries: &[PayloadBatchEntry<'_>],
        force_durable: bool,
    ) -> Result<PayloadBatchCommit, FilePayloadStoreError> {
        if entries.is_empty() {
            return Ok(PayloadBatchCommit {
                intent_path: PathBuf::new(),
            });
        }

        let durable_sync = force_durable || matches!(self.sync_mode, LocalPayloadSyncMode::Durable);
        let mut prepared_dirs = HashSet::new();
        let mut prepared = Vec::with_capacity(entries.len());
        for entry in entries {
            let payload_path = self.payload_object_path(entry.object_id);
            let payload_dir = payload_path
                .parent()
                .ok_or_else(|| {
                    io::Error::other(format!(
                        "payload path has no parent directory: {}",
                        payload_path.display()
                    ))
                })?
                .to_path_buf();
            if prepared_dirs.insert(payload_dir.clone()) {
                std::fs::create_dir_all(&payload_dir)?;
            }
            prepared.push(PreparedBatchPayload {
                entry: *entry,
                payload_path,
                payload_dir,
            });
        }
        let mut staged = self.stage_batch_payloads(&prepared, durable_sync)?;

        let intent = self.write_batch_payload_intent(&staged, durable_sync)?;
        for entry in &mut staged {
            // On failure the intent owns published outputs and Drop removes remaining temps.
            self.commit_staged_batch_payload(entry, durable_sync)?;
            let object_id = entry.entry.object_id;
            self.invalidate_cached_read_handle(object_id);
            self.install_staged_read_handle(object_id, entry.read_handle.take());
        }

        if durable_sync {
            self.sync_directory_put_barrier(&self.layout.tmp_dir)?;
            for dir in prepared_dirs {
                self.sync_directory_put_barrier(&dir)?;
            }
        }
        #[cfg(test)]
        if !durable_sync {
            for staged_entry in &staged {
                self.record_grouped_sync_targets(
                    staged_entry.entry.object_id,
                    &staged_entry.payload_dir,
                );
            }
        }
        Ok(PayloadBatchCommit {
            intent_path: intent,
        })
    }

    fn stage_batch_payloads<'a>(
        &self,
        prepared: &[PreparedBatchPayload<'a>],
        durable_sync: bool,
    ) -> Result<Vec<StagedBatchPayload<'a>>, FilePayloadStoreError> {
        let concurrency = batch_staging_concurrency(prepared.len(), durable_sync);
        let retained_from = prepared
            .len()
            .saturating_sub(self.shared.read_handles.capacity());
        if concurrency <= 1 {
            return prepared
                .iter()
                .enumerate()
                .map(|(idx, entry)| {
                    self.stage_one_batch_payload(entry, durable_sync, idx >= retained_from)
                })
                .collect();
        }

        let mut staged = Vec::with_capacity(prepared.len());
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..concurrency)
                .map(|worker_idx| {
                    scope.spawn(move || {
                        #[cfg(test)]
                        self.shared
                            .write_counters
                            .staging_worker_starts
                            .fetch_add(1, Ordering::Relaxed);
                        let mut unbuffered_scratch = platform::UnbufferedWriteBuffer::new();
                        let mut worker_staged = Vec::new();
                        for idx in (worker_idx..prepared.len()).step_by(concurrency) {
                            worker_staged.push((
                                idx,
                                self.stage_one_batch_payload_with_unbuffered_buffer(
                                    &prepared[idx],
                                    durable_sync,
                                    &mut unbuffered_scratch,
                                    idx >= retained_from,
                                )?,
                            ));
                        }
                        Ok::<_, FilePayloadStoreError>(worker_staged)
                    })
                })
                .collect();
            let mut first_error = None;
            for handle in handles {
                match handle.join() {
                    Ok(Ok(mut worker_staged)) => staged.append(&mut worker_staged),
                    Ok(Err(error)) => {
                        if first_error.is_none() {
                            first_error = Some(error);
                        }
                    }
                    Err(_) => {
                        if first_error.is_none() {
                            first_error = Some(FilePayloadStoreError::Io(io::Error::other(
                                "payload batch staging worker panicked",
                            )));
                        }
                    }
                }
            }
            match first_error {
                Some(error) => Err(error),
                None => Ok(()),
            }
        })?;
        staged.sort_by_key(|(idx, _)| *idx);
        Ok(staged
            .into_iter()
            .map(|(_, staged_entry)| staged_entry)
            .collect())
    }

    fn stage_one_batch_payload<'a>(
        &self,
        entry: &PreparedBatchPayload<'a>,
        durable_sync: bool,
        retain_read_handle: bool,
    ) -> Result<StagedBatchPayload<'a>, FilePayloadStoreError> {
        let mut unbuffered_scratch = platform::UnbufferedWriteBuffer::new();
        self.stage_one_batch_payload_with_unbuffered_buffer(
            entry,
            durable_sync,
            &mut unbuffered_scratch,
            retain_read_handle,
        )
    }

    fn stage_one_batch_payload_with_unbuffered_buffer<'a>(
        &self,
        entry: &PreparedBatchPayload<'a>,
        durable_sync: bool,
        unbuffered_scratch: &mut platform::UnbufferedWriteBuffer,
        retain_read_handle: bool,
    ) -> Result<StagedBatchPayload<'a>, FilePayloadStoreError> {
        // Before the intent exists, lightweight recovery can find a staged file
        // only in the runtime temp tree. This also covers fast batch writes.
        let staged_file = self.write_temp_payload_file_with_unbuffered_buffer(
            &self.layout.tmp_dir,
            entry.entry.object_id,
            entry.entry.data,
            durable_sync,
            unbuffered_scratch,
        )?;
        Ok(StagedBatchPayload {
            entry: entry.entry,
            payload_path: entry.payload_path.clone(),
            payload_dir: entry.payload_dir.clone(),
            temp_path: staged_file.path,
            read_handle: staged_read_handle(
                staged_file.file,
                staged_file.io_mode,
                retain_read_handle,
            ),
        })
    }

    /// Removes the payload for `object_id`, if present; reports non-NotFound errors.
    pub fn remove(&self, object_id: u64) -> Result<(), FilePayloadStoreError> {
        self.invalidate_runtime_state(&[object_id]);
        let payload_path = self.payload_object_path(object_id);
        #[cfg(test)]
        if self
            .shared
            .fail_remove
            .lock()
            .take_if(|id| *id == object_id)
            .is_some()
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "injected payload unlink failure",
            )
            .into());
        }
        #[cfg(test)]
        if self.shared.reopen_before_remove.lock().take() == Some(object_id) {
            self.cached_read_handle(object_id).unwrap();
        }
        let result = std::fs::remove_file(&payload_path);
        // A reader may have reopened the old file between invalidation and unlink.
        self.invalidate_cached_read_handle(object_id);
        match result {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => {
                warn!(
                    object_id,
                    path = %payload_path.display(),
                    error = ?error,
                    "local payload runtime payload remove failed"
                );
                Err(error.into())
            }
        }
    }

    /// Attempts every payload removal and returns the first non-NotFound error.
    pub fn remove_batch(&self, object_ids: &[u64]) -> Result<(), FilePayloadStoreError> {
        let mut first_error = None;
        for object_id in object_ids {
            if let Err(error) = self.remove(*object_id) {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Clears cached reads and pending object syncs without filesystem deletion.
    pub(crate) fn invalidate_runtime_state(&self, object_ids: &[u64]) {
        for &object_id in object_ids {
            self.invalidate_cached_read_handle(object_id);
        }
        #[cfg(test)]
        {
            let mut pending = self.shared.pending_grouped_sync.object_ids.lock();
            for object_id in object_ids {
                pending.remove(object_id);
            }
        }
    }

    /// Records final paths before the runtime relinquishes their index ownership.
    pub(crate) fn prepare_removal(
        &self,
        object_ids: &[u64],
    ) -> Result<PayloadBatchCommit, FilePayloadStoreError> {
        // Canonical final paths and maximum-width object IDs fit in 129 bytes per record.
        let mut content = String::with_capacity(27 + object_ids.len() * 129);
        content.push_str("version=1\nphase=committing\n");
        for &object_id in object_ids {
            let relative = self.layout.payload_object_relative_path(object_id);
            let _ = write!(content, "object={object_id}|final_hex=");
            write_batch_intent_path_hex(&mut content, &relative);
            content.push('\n');
        }
        let intent_path = self.write_payload_intent(
            &content,
            matches!(self.sync_mode, LocalPayloadSyncMode::Durable),
        )?;
        Ok(PayloadBatchCommit { intent_path })
    }

    /// Removes unindexed payloads before retiring their shared recovery intent.
    pub(crate) fn rollback_batch(
        &self,
        object_ids: &[u64],
        commit: PayloadBatchCommit,
    ) -> Result<(), FilePayloadStoreError> {
        let mut first_error = self.remove_batch(object_ids).err();
        if matches!(self.sync_mode, LocalPayloadSyncMode::Durable) {
            let mut synced_shards = HashSet::new();
            for &object_id in object_ids {
                let payload_path = self.payload_object_path(object_id);
                let Some(payload_dir) = payload_path.parent() else {
                    first_error.get_or_insert_with(|| {
                        io::Error::new(io::ErrorKind::InvalidInput, "payload path has no parent")
                            .into()
                    });
                    continue;
                };
                // Persist all attempted deletions even when another removal fails.
                if (object_ids.len() == 1
                    || synced_shards.insert(LocalPayloadLayout::payload_shard(object_id)))
                    && let Err(error) = self.sync_directory_put_barrier(payload_dir)
                {
                    // A never-created shard has no deletion to persist.
                    if !matches!(&error, FilePayloadStoreError::Io(error)
                    if error.kind() == io::ErrorKind::NotFound)
                    {
                        first_error.get_or_insert(error);
                    }
                }
            }
        }
        if let Some(error) = first_error {
            return Err(error);
        }
        commit.complete();
        Ok(())
    }

    /// Flushes and syncs pending payload writes according to the configured sync mode.
    pub fn sync_data(&self) -> Result<(), FilePayloadStoreError> {
        if matches!(self.sync_mode, LocalPayloadSyncMode::Fast) {
            // ponytail: Fast mode is throughput-first; use Durable mode when
            // crash-safe payload fsync/dirsync is required.
            #[cfg(test)]
            self.clear_grouped_sync_targets();
            return Ok(());
        }

        for dir in [
            self.layout.payload_objects_dir.as_path(),
            self.layout.payload_root.as_path(),
            self.layout.runtime_root.as_path(),
        ] {
            self.sync_directory_grouped_barrier(dir)?;
        }
        Ok(())
    }

    fn write_temp_payload_file(
        &self,
        temp_dir: &Path,
        object_id: u64,
        data: &[u8],
        sync_file_data: bool,
    ) -> Result<StagedPayloadFile, FilePayloadStoreError> {
        let mut unbuffered_scratch = platform::UnbufferedWriteBuffer::new();
        self.write_temp_payload_file_with_unbuffered_buffer(
            temp_dir,
            object_id,
            data,
            sync_file_data,
            &mut unbuffered_scratch,
        )
    }

    fn write_temp_payload_file_with_unbuffered_buffer(
        &self,
        temp_dir: &Path,
        object_id: u64,
        data: &[u8],
        sync_file_data: bool,
        unbuffered_scratch: &mut platform::UnbufferedWriteBuffer,
    ) -> Result<StagedPayloadFile, FilePayloadStoreError> {
        #[cfg(test)]
        let _staging_probe = self.enter_test_staging_probe();

        if self.write_mode == LocalPayloadWriteMode::UnbufferedFast {
            let unbuffered_temp_path = self.try_write_temp_payload_file_unbuffered(
                temp_dir,
                object_id,
                data,
                sync_file_data,
                unbuffered_scratch,
            )?;
            if let Some(staged_file) = unbuffered_temp_path {
                return Ok(staged_file);
            }
            #[cfg(test)]
            self.shared
                .write_counters
                .unbuffered_write_fallbacks
                .fetch_add(1, Ordering::Relaxed);
        }

        let (mut temp_file, temp_path) = self.create_temp_file(temp_dir, object_id)?;
        let mut write = || -> io::Result<()> {
            #[cfg(test)]
            if *self.shared.fail_partial_write.lock() == Some(object_id) {
                platform::write_all(&mut temp_file, &data[..1])?;
                return Err(io::Error::from(io::ErrorKind::StorageFull));
            }
            platform::write_all(&mut temp_file, data)?;
            if sync_file_data {
                platform::sync_data(&temp_file)?;
                self.shared
                    .barrier_counters
                    .per_put_file_sync_calls
                    .fetch_add(1, Ordering::Relaxed);
            }
            Ok(())
        };
        if let Err(error) = write() {
            drop(temp_file);
            let _ = std::fs::remove_file(&temp_path);
            return Err(error.into());
        }
        Ok(StagedPayloadFile {
            path: temp_path,
            file: temp_file,
            io_mode: PayloadFileIoMode::Buffered,
        })
    }

    fn try_write_temp_payload_file_unbuffered(
        &self,
        temp_dir: &Path,
        object_id: u64,
        data: &[u8],
        sync_file_data: bool,
        unbuffered_scratch: &mut platform::UnbufferedWriteBuffer,
    ) -> Result<Option<StagedPayloadFile>, FilePayloadStoreError> {
        if !platform::can_write_unbuffered_payload(data, platform::MINIMUM_UNBUFFERED_ALIGNMENT) {
            return Ok(None);
        }

        let (mut temp_file, temp_path) = match self.create_temp_file_with_opener(
            temp_dir,
            object_id,
            platform::create_new_unbuffered_write,
        ) {
            Ok(opened) => opened,
            Err(FilePayloadStoreError::Io(error))
                if platform::is_unbuffered_io_unsupported_error(&error) =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error),
        };

        #[cfg(test)]
        let alignment = (*self.shared.unbuffered_write_alignment_override.lock())
            .or_else(|| platform::unbuffered_alignment_for_file(&temp_file));
        #[cfg(not(test))]
        let alignment = platform::unbuffered_alignment_for_file(&temp_file);
        let Some(unbuffered_alignment) =
            alignment.filter(|&alignment| platform::can_write_unbuffered_payload(data, alignment))
        else {
            drop(temp_file);
            let _ = std::fs::remove_file(&temp_path);
            return Ok(None);
        };

        #[cfg(test)]
        self.shared
            .write_counters
            .unbuffered_write_attempts
            .fetch_add(1, Ordering::Relaxed);

        if let Err(error) = platform::write_all_unbuffered_with_buffer(
            &mut temp_file,
            data,
            unbuffered_scratch,
            unbuffered_alignment,
        ) {
            drop(temp_file);
            let _ = std::fs::remove_file(&temp_path);
            if platform::is_unbuffered_io_unsupported_error(&error) {
                return Ok(None);
            }
            return Err(FilePayloadStoreError::Io(error));
        }

        if sync_file_data {
            if let Err(error) = platform::sync_data(&temp_file) {
                drop(temp_file);
                let _ = std::fs::remove_file(&temp_path);
                return Err(FilePayloadStoreError::Io(error));
            }
            self.shared
                .barrier_counters
                .per_put_file_sync_calls
                .fetch_add(1, Ordering::Relaxed);
        }
        #[cfg(test)]
        self.shared
            .write_counters
            .unbuffered_write_successes
            .fetch_add(1, Ordering::Relaxed);
        Ok(Some(StagedPayloadFile {
            path: temp_path,
            file: temp_file,
            io_mode: if cfg!(windows) {
                PayloadFileIoMode::Unbuffered
            } else {
                PayloadFileIoMode::Buffered
            },
        }))
    }

    fn commit_staged_batch_payload(
        &self,
        staged: &mut StagedBatchPayload<'_>,
        durable_sync: bool,
    ) -> Result<(), FilePayloadStoreError> {
        match platform::rename_atomic(&staged.temp_path, &staged.payload_path) {
            Ok(()) => {
                staged.temp_path.clear();
                Ok(())
            }
            Err(error) if platform::is_cross_device_link_error(&error) => {
                let retain_read_handle = staged.read_handle.take().is_some();
                if std::fs::remove_file(&staged.temp_path).is_ok() {
                    staged.temp_path.clear();
                }
                let payload_local_temp = self.write_temp_payload_file(
                    &staged.payload_dir,
                    staged.entry.object_id,
                    staged.entry.data,
                    durable_sync,
                )?;
                if let Err(rename_error) =
                    platform::rename_atomic(&payload_local_temp.path, &staged.payload_path)
                {
                    let _ = std::fs::remove_file(&payload_local_temp.path);
                    return Err(FilePayloadStoreError::Io(rename_error));
                }
                staged.read_handle = staged_read_handle(
                    payload_local_temp.file,
                    payload_local_temp.io_mode,
                    retain_read_handle,
                );
                Ok(())
            }
            Err(error) => Err(FilePayloadStoreError::Io(error)),
        }
    }

    fn write_batch_payload_intent(
        &self,
        staged: &[StagedBatchPayload<'_>],
        durable_sync: bool,
    ) -> Result<PathBuf, FilePayloadStoreError> {
        let mut content = String::new();
        // Retain the v1 phase header for compatibility; recovery uses index presence.
        content.push_str("version=1\nphase=committing\n");
        for entry in staged {
            let object_id = entry.entry.object_id;
            let temp = self.intent_relative_path(&entry.temp_path)?;
            let final_path = self.intent_relative_path(&entry.payload_path)?;
            let _ = write!(content, "object={object_id}|temp_hex=");
            write_batch_intent_path_hex(&mut content, temp);
            content.push_str("|final_hex=");
            write_batch_intent_path_hex(&mut content, final_path);
            content.push('\n');
        }
        self.write_payload_intent(&content, durable_sync)
    }

    fn write_payload_intent(
        &self,
        content: &str,
        durable_sync: bool,
    ) -> Result<PathBuf, FilePayloadStoreError> {
        let parent = self.layout.tmp_dir.join(LOCAL_PAYLOAD_BATCH_INTENT_DIR);
        let path = parent.join(format!(
            "batch-{}.{}",
            next_batch_intent_token(),
            LOCAL_PAYLOAD_BATCH_INTENT_FILE_EXTENSION
        ));
        let temp_path = parent.join(format!("{}.tmp", next_batch_intent_token()));
        let result = (|| {
            let mut temp_file = File::create(&temp_path)?;
            platform::write_all(&mut temp_file, content.as_bytes())?;
            if durable_sync {
                platform::sync_data(&temp_file)?;
                self.shared
                    .barrier_counters
                    .per_put_file_sync_calls
                    .fetch_add(1, Ordering::Relaxed);
            }
            drop(temp_file);
            platform::rename_atomic(&temp_path, &path)?;
            if durable_sync && let Err(error) = self.sync_directory_put_barrier(&parent) {
                // No payload or index mutation has started, so this marker owns no output.
                let _ = std::fs::remove_file(&path);
                return Err(error);
            }
            Ok(path)
        })();
        if result.is_err() {
            let _ = std::fs::remove_file(temp_path);
        }
        result
    }

    fn intent_relative_path<'a>(&self, path: &'a Path) -> Result<&'a Path, FilePayloadStoreError> {
        let relative = path.strip_prefix(&self.layout.runtime_root).map_err(|_| {
            io::Error::other(format!(
                "batch intent path is outside runtime root: {}",
                path.display()
            ))
        })?;
        Ok(relative)
    }

    #[cfg(test)]
    fn write_mode_snapshot(&self) -> PayloadWriteSnapshot {
        PayloadWriteSnapshot {
            unbuffered_write_attempts: self
                .shared
                .write_counters
                .unbuffered_write_attempts
                .load(Ordering::Relaxed),
            unbuffered_write_successes: self
                .shared
                .write_counters
                .unbuffered_write_successes
                .load(Ordering::Relaxed),
            unbuffered_write_fallbacks: self
                .shared
                .write_counters
                .unbuffered_write_fallbacks
                .load(Ordering::Relaxed),
            max_staging_writes: self
                .shared
                .write_counters
                .max_staging_writes
                .load(Ordering::Relaxed),
            staging_worker_starts: self
                .shared
                .write_counters
                .staging_worker_starts
                .load(Ordering::Relaxed),
        }
    }

    #[cfg(test)]
    fn set_test_staging_delay_ms(&self, delay_ms: u64) {
        self.shared
            .write_counters
            .staging_delay_ms
            .store(delay_ms, Ordering::Relaxed);
    }

    #[cfg(test)]
    fn enter_test_staging_probe(&self) -> TestStagingProbeGuard<'_> {
        let active = self
            .shared
            .write_counters
            .active_staging_writes
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        update_max_atomic(&self.shared.write_counters.max_staging_writes, active);
        let delay_ms = self
            .shared
            .write_counters
            .staging_delay_ms
            .load(Ordering::Relaxed);
        if delay_ms > 0 {
            std::thread::sleep(std::time::Duration::from_millis(delay_ms));
        }
        TestStagingProbeGuard {
            counters: &self.shared.write_counters,
        }
    }

    #[cfg(test)]
    pub(crate) fn sync_barrier_snapshot(&self) -> SyncBarrierSnapshot {
        SyncBarrierSnapshot {
            per_put_file_sync_calls: self
                .shared
                .barrier_counters
                .per_put_file_sync_calls
                .load(Ordering::Relaxed),
            per_put_dir_sync_calls: self
                .shared
                .barrier_counters
                .per_put_dir_sync_calls
                .load(Ordering::Relaxed),
            grouped_file_sync_calls: self
                .shared
                .barrier_counters
                .grouped_file_sync_calls
                .load(Ordering::Relaxed),
            grouped_dir_sync_calls: self
                .shared
                .barrier_counters
                .grouped_dir_sync_calls
                .load(Ordering::Relaxed),
            pending_grouped_file_syncs: self.shared.pending_grouped_sync.object_ids.lock().len(),
            pending_grouped_dir_syncs: self.shared.pending_grouped_sync.directories.lock().len(),
        }
    }

    fn create_temp_file(
        &self,
        temp_dir: &Path,
        object_id: u64,
    ) -> Result<(File, PathBuf), FilePayloadStoreError> {
        self.create_temp_file_with_opener(temp_dir, object_id, platform::create_new_buffered_write)
    }

    fn create_temp_file_with_opener(
        &self,
        temp_dir: &Path,
        object_id: u64,
        mut opener: impl FnMut(&Path) -> io::Result<File>,
    ) -> Result<(File, PathBuf), FilePayloadStoreError> {
        #[cfg(test)]
        self.shared
            .write_counters
            .temp_file_create_attempts
            .fetch_add(1, Ordering::Relaxed);
        let process_id = std::process::id();
        for _ in 0..TEMP_FILE_CREATE_ATTEMPTS {
            let sequence = TEMP_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
            let candidate = temp_dir.join(format!(
                "{object_id:016x}-{process_id:08x}-{sequence:016x}{TEMP_FILE_SUFFIX}"
            ));
            match opener(&candidate) {
                Ok(file) => return Ok((file, candidate)),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error.into()),
            }
        }

        Err(FilePayloadStoreError::TempFileCreateExhausted {
            object_id,
            dir: temp_dir.to_path_buf(),
        })
    }

    #[cfg(test)]
    fn read_mode_snapshot(&self) -> PayloadReadSnapshot {
        PayloadReadSnapshot {
            payload_path_builds: self
                .shared
                .read_counters
                .payload_path_builds
                .load(Ordering::Relaxed),
            unbuffered_read_attempts: self
                .shared
                .read_counters
                .unbuffered_read_attempts
                .load(Ordering::Relaxed),
            unbuffered_read_successes: self
                .shared
                .read_counters
                .unbuffered_read_successes
                .load(Ordering::Relaxed),
            unbuffered_read_fallbacks: self
                .shared
                .read_counters
                .unbuffered_read_fallbacks
                .load(Ordering::Relaxed),
        }
    }

    fn read_into_buffered_fallback(
        &self,
        object_id: u64,
        data_offset: usize,
        start: u64,
        out: &mut [u8],
    ) -> Option<usize> {
        #[cfg(test)]
        self.shared
            .read_counters
            .unbuffered_read_fallbacks
            .fetch_add(1, Ordering::Relaxed);

        let file = match self.cached_buffered_read_fallback_handle(object_id) {
            Ok(file) => file,
            Err(error) => {
                warn!(
                    object_id,
                    data_offset,
                    path = %self.payload_object_path(object_id).display(),
                    error = ?error,
                    "local payload runtime payload buffered read fallback open failed"
                );
                return None;
            }
        };
        match payload_read_stage(object_id, "buffered_read", || {
            platform::pread(file.as_ref(), out, start)
        }) {
            Ok(read) => Some(read),
            Err(error) => {
                warn!(
                    object_id,
                    data_offset,
                    path = %self.payload_object_path(object_id).display(),
                    error = ?error,
                    "local payload runtime payload buffered read fallback failed"
                );
                None
            }
        }
    }

    fn try_read_into_unbuffered(
        &self,
        object_id: u64,
        file: &File,
        alignment: usize,
        start: u64,
        out: &mut [u8],
    ) -> io::Result<Option<usize>> {
        if !platform::can_read_unbuffered_range(start, out.len(), alignment) {
            return Ok(None);
        }

        #[cfg(test)]
        self.shared
            .read_counters
            .unbuffered_read_attempts
            .fetch_add(1, Ordering::Relaxed);

        // Aligned destinations are read directly and leave pooled scratch for other readers.
        #[cfg(windows)]
        let pooled = !platform::is_windows_unbuffered_ptr_aligned(out.as_ptr() as usize, alignment);
        #[cfg(windows)]
        let mut scratch = if pooled {
            self.shared
                .unbuffered_read_scratch
                .lock()
                .pop()
                .unwrap_or_default()
        } else {
            platform::UnbufferedReadBuffer::new()
        };
        #[cfg(not(windows))]
        let mut scratch = platform::UnbufferedReadBuffer::new();
        let result = payload_read_stage(object_id, "unbuffered_read", || {
            platform::read_unbuffered_with_buffer(file, out, start, &mut scratch, alignment)
        });
        // Recycle only after the synchronous read returned; oversized or surplus buffers drop.
        #[cfg(windows)]
        if pooled && scratch.retained_bytes() <= MAX_RETAINED_UNBUFFERED_READ_BUFFER_BYTES {
            let mut pool = self.shared.unbuffered_read_scratch.lock();
            if pool.len() < MAX_POOLED_UNBUFFERED_READ_BUFFERS {
                pool.push(scratch);
            }
        }
        match result {
            Ok(read) => {
                #[cfg(test)]
                self.shared
                    .read_counters
                    .unbuffered_read_successes
                    .fetch_add(1, Ordering::Relaxed);
                Ok(Some(read))
            }
            Err(error) if platform::is_unbuffered_io_unsupported_error(&error) => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn open_for_read(&self, path: &Path) -> io::Result<(File, PayloadFileIoMode)> {
        if self.read_mode == LocalPayloadReadMode::Unbuffered {
            match platform::open_read_only_unbuffered(path) {
                Err(error) if platform::is_unbuffered_io_unsupported_error(&error) => {
                    platform::open_read_only(path).map(|file| (file, PayloadFileIoMode::Buffered))
                }
                Ok(file) => Ok((file, PayloadFileIoMode::Unbuffered)),
                Err(error) => Err(error),
            }
        } else {
            platform::open_read_only(path).map(|file| (file, PayloadFileIoMode::Buffered))
        }
    }

    fn cached_read_handle(&self, object_id: u64) -> io::Result<Arc<CachedReadHandle>> {
        self.cached_read_handle_from_cache(object_id, &self.shared.read_handles, |this, path| {
            this.open_for_read(path)
        })
    }

    fn cached_buffered_read_fallback_handle(
        &self,
        object_id: u64,
    ) -> io::Result<Arc<CachedReadHandle>> {
        #[cfg(windows)]
        if let Some(file) = self.cached_buffered_read_handle(object_id) {
            return Ok(file);
        }
        self.cached_read_handle_from_cache(
            object_id,
            &self.shared.buffered_read_fallback_handles,
            |_this, path| {
                platform::open_read_only(path).map(|file| (file, PayloadFileIoMode::Buffered))
            },
        )
    }

    #[cfg(windows)]
    fn cached_buffered_read_handle(&self, object_id: u64) -> Option<Arc<CachedReadHandle>> {
        let handle = self.shared.read_handles.shards[read_fd_shard_idx(object_id)]
            .lock()
            .get(&object_id)
            .filter(|file| file.io_mode == PayloadFileIoMode::Buffered)
            .cloned();
        if handle.is_some() {
            self.shared
                .read_handles
                .hits
                .fetch_add(1, Ordering::Relaxed);
        }
        handle
    }

    fn cached_read_handle_from_cache(
        &self,
        object_id: u64,
        cache: &ReadHandleCache,
        mut opener: impl FnMut(&Self, &Path) -> io::Result<(File, PayloadFileIoMode)>,
    ) -> io::Result<Arc<CachedReadHandle>> {
        let shard = read_fd_shard_idx(object_id);
        let generation = {
            let mut handles = cache.shards[shard].lock();
            if let Some(file) = handles.get(&object_id).cloned() {
                cache.hits.fetch_add(1, Ordering::Relaxed);
                return Ok(file);
            }
            cache.generations[shard].load(Ordering::Relaxed)
        };

        cache.misses.fetch_add(1, Ordering::Relaxed);
        let path = self.payload_object_path(object_id);
        let opened = match payload_read_stage(object_id, "descriptor_open", || opener(self, &path))
        {
            Ok(file) => file,
            Err(first_error) if platform::is_too_many_open_files_error(&first_error) => {
                let evicted = self.evict_cached_read_handles_under_pressure();
                debug!(
                    object_id,
                    path = %path.display(),
                    evicted,
                    error = ?first_error,
                    "local payload runtime read descriptor cache evicted entries after descriptor exhaustion"
                );
                if evicted == 0 {
                    return Err(first_error);
                }
                payload_read_stage(object_id, "descriptor_open_retry", || opener(self, &path))?
            }
            Err(error) => return Err(error),
        };
        let (file, io_mode) = opened;
        let file = Arc::new(CachedReadHandle::new(file, io_mode));
        if let Err(error) = platform::advise_random(file.as_ref()) {
            warn!(
                object_id,
                path = %path.display(),
                error = ?error,
                "local payload runtime payload open advise_random failed"
            );
        }

        let mut handles = cache.shards[shard].lock();
        if let Some(existing) = handles.get(&object_id).cloned() {
            cache.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(existing);
        }
        if cache.generations[shard].load(Ordering::Relaxed) == generation {
            cache.insert_and_unlock(handles, object_id, Arc::clone(&file));
        }
        Ok(file)
    }

    fn install_staged_read_handle(
        &self,
        object_id: u64,
        staged_handle: Option<Arc<CachedReadHandle>>,
    ) {
        #[cfg(not(windows))]
        let _ = (object_id, staged_handle);
        #[cfg(windows)]
        {
            let Some(handle) = staged_handle else {
                return;
            };
            if handle.io_mode == PayloadFileIoMode::Unbuffered
                && self.read_mode != LocalPayloadReadMode::Unbuffered
            {
                return;
            }
            if let Err(error) = platform::advise_random(handle.as_ref()) {
                warn!(
                    object_id,
                    path = %self.payload_object_path(object_id).display(),
                    error = ?error,
                    "local payload runtime staged handle advise_random failed"
                );
            }
            // Overwrite: a racing reader may have cached the replaced file since invalidation.
            let cache = &self.shared.read_handles;
            let handles = cache.shards[read_fd_shard_idx(object_id)].lock();
            cache.insert_and_unlock(handles, object_id, handle);
        }
    }

    fn payload_object_path(&self, object_id: u64) -> PathBuf {
        #[cfg(test)]
        self.shared
            .read_counters
            .payload_path_builds
            .fetch_add(1, Ordering::Relaxed);
        self.layout.payload_object_path(object_id)
    }

    fn evict_cached_read_handles_under_pressure(&self) -> usize {
        self.shared.read_handles.evict_under_pressure()
            + self
                .shared
                .buffered_read_fallback_handles
                .evict_under_pressure()
    }

    fn invalidate_cached_read_handle(&self, object_id: u64) {
        let shard = read_fd_shard_idx(object_id);
        for cache in [
            &self.shared.read_handles,
            &self.shared.buffered_read_fallback_handles,
        ] {
            let mut handles = cache.shards[shard].lock();
            cache.generations[shard].fetch_add(1, Ordering::Relaxed);
            let displaced = handles.pop(&object_id);
            drop(handles);
            drop(displaced);
        }
    }

    #[cfg(test)]
    fn record_grouped_sync_targets(&self, object_id: u64, payload_dir: &Path) {
        let mut object_ids = self.shared.pending_grouped_sync.object_ids.lock();
        object_ids.insert(object_id);
        drop(object_ids);

        let mut directories = self.shared.pending_grouped_sync.directories.lock();
        if !directories.contains(payload_dir) {
            directories.insert(payload_dir.to_path_buf());
        }
    }

    #[cfg(test)]
    fn clear_grouped_sync_targets(&self) {
        self.shared.pending_grouped_sync.object_ids.lock().clear();
        self.shared.pending_grouped_sync.directories.lock().clear();
    }

    #[cfg(test)]
    fn take_grouped_sync_targets(&self) -> (Vec<u64>, Vec<PathBuf>) {
        let object_ids = {
            let mut object_ids = self.shared.pending_grouped_sync.object_ids.lock();
            object_ids.drain().collect()
        };
        let directories = {
            let mut directories = self.shared.pending_grouped_sync.directories.lock();
            directories.drain().collect()
        };
        (object_ids, directories)
    }

    #[cfg(test)]
    fn requeue_grouped_sync_targets(&self, object_ids: &[u64], directories: &[PathBuf]) {
        if !object_ids.is_empty() {
            let mut pending_object_ids = self.shared.pending_grouped_sync.object_ids.lock();
            pending_object_ids.extend(object_ids.iter().copied());
        }
        if !directories.is_empty() {
            let mut pending_directories = self.shared.pending_grouped_sync.directories.lock();
            pending_directories.extend(directories.iter().cloned());
        }
    }

    #[cfg(test)]
    fn sync_pending_grouped_targets<SyncFile, SyncDir>(
        &self,
        pending_object_ids: Vec<u64>,
        pending_dirs: Vec<PathBuf>,
        mut sync_file: SyncFile,
        mut sync_dir: SyncDir,
    ) -> Result<(), FilePayloadStoreError>
    where
        SyncFile: FnMut(u64) -> Result<(), FilePayloadStoreError>,
        SyncDir: FnMut(&Path) -> Result<(), FilePayloadStoreError>,
    {
        for (index, &object_id) in pending_object_ids.iter().enumerate() {
            if let Err(error) = sync_file(object_id) {
                self.requeue_grouped_sync_targets(&pending_object_ids[index..], &pending_dirs);
                return Err(error);
            }
        }
        for (index, dir) in pending_dirs.iter().enumerate() {
            if let Err(error) = sync_dir(dir) {
                self.requeue_grouped_sync_targets(&[], &pending_dirs[index..]);
                return Err(error);
            }
        }
        Ok(())
    }

    fn sync_directory_put_barrier(&self, dir: &Path) -> Result<(), FilePayloadStoreError> {
        #[cfg(test)]
        {
            let mut failure = self.shared.fail_directory_sync.lock();
            if failure.as_deref() == Some(dir) {
                failure.take();
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "injected directory sync failure",
                )
                .into());
            }
        }
        platform::sync_directory(dir)?;
        self.shared
            .barrier_counters
            .per_put_dir_sync_calls
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn fail_next_directory_sync_for_test(&self, dir: &Path) {
        *self.shared.fail_directory_sync.lock() = Some(dir.to_path_buf());
    }

    #[cfg(test)]
    pub(super) fn reopen_before_remove_for_test(&self, object_id: u64) {
        *self.shared.reopen_before_remove.lock() = Some(object_id);
    }

    #[cfg(test)]
    pub(crate) fn fail_next_remove_for_test(&self, object_id: u64) {
        *self.shared.fail_remove.lock() = Some(object_id);
    }

    fn sync_directory_grouped_barrier(&self, dir: &Path) -> Result<(), FilePayloadStoreError> {
        match platform::sync_directory(dir) {
            Ok(()) => {
                self.shared
                    .barrier_counters
                    .grouped_dir_sync_calls
                    .fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    #[cfg(test)]
    fn read_handle_stats(&self) -> ReadHandleStats {
        ReadHandleStats {
            hits: self.shared.read_handles.hits.load(Ordering::Relaxed)
                + self
                    .shared
                    .buffered_read_fallback_handles
                    .hits
                    .load(Ordering::Relaxed),
            misses: self.shared.read_handles.misses.load(Ordering::Relaxed)
                + self
                    .shared
                    .buffered_read_fallback_handles
                    .misses
                    .load(Ordering::Relaxed),
            evictions: self.shared.read_handles.evictions.load(Ordering::Relaxed)
                + self
                    .shared
                    .buffered_read_fallback_handles
                    .evictions
                    .load(Ordering::Relaxed),
            cached: self
                .shared
                .read_handles
                .shards
                .iter()
                .map(|shard| shard.lock().len())
                .sum::<usize>()
                + self
                    .shared
                    .buffered_read_fallback_handles
                    .shards
                    .iter()
                    .map(|shard| shard.lock().len())
                    .sum::<usize>(),
        }
    }

    #[cfg(test)]
    fn read_handle_family_capacity_for_test(&self) -> usize {
        self.shared.read_handles.capacity()
    }

    #[cfg(test)]
    fn shared_state_arc_count_for_test(&self) -> usize {
        Arc::strong_count(&self.shared)
    }
}

#[repr(align(128))]
#[derive(Debug)]
struct ReadHandleCache {
    shards: [Mutex<LruCache<u64, Arc<CachedReadHandle>>>; READ_FD_CACHE_SHARDS],
    // Accessed only under the corresponding shard lock, including on empty misses.
    generations: [AtomicU64; READ_FD_CACHE_SHARDS],
    hits: CachePaddedAtomicU64,
    misses: CachePaddedAtomicU64,
    evictions: CachePaddedAtomicU64,
}

#[derive(Debug)]
struct CachedReadHandle {
    file: File,
    io_mode: PayloadFileIoMode,
    #[cfg(windows)]
    unbuffered_alignment: OnceLock<Option<usize>>,
    #[cfg(all(windows, test))]
    alignment_discoveries: std::sync::atomic::AtomicUsize,
}

impl CachedReadHandle {
    fn new(file: File, io_mode: PayloadFileIoMode) -> Self {
        Self {
            file,
            io_mode,
            #[cfg(windows)]
            unbuffered_alignment: OnceLock::new(),
            #[cfg(all(windows, test))]
            alignment_discoveries: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn unbuffered_alignment(&self) -> Option<usize> {
        #[cfg(windows)]
        {
            if self.io_mode != PayloadFileIoMode::Unbuffered {
                return None;
            }
            *self.unbuffered_alignment.get_or_init(|| {
                #[cfg(test)]
                self.alignment_discoveries.fetch_add(1, Ordering::Relaxed);
                platform::unbuffered_alignment_for_file(&self.file)
            })
        }
        #[cfg(not(windows))]
        {
            let _ = self.io_mode;
            platform::unbuffered_alignment_for_file(&self.file)
        }
    }
}

impl std::ops::Deref for CachedReadHandle {
    type Target = File;

    fn deref(&self) -> &Self::Target {
        &self.file
    }
}

impl ReadHandleCache {
    fn new(capacity: usize) -> Self {
        let shard_cap = read_fd_cache_shard_cap(capacity);
        Self {
            shards: array::from_fn(|_| Mutex::new(LruCache::new(shard_cap))),
            generations: array::from_fn(|_| AtomicU64::new(0)),
            hits: CachePaddedAtomicU64::new(0),
            misses: CachePaddedAtomicU64::new(0),
            evictions: CachePaddedAtomicU64::new(0),
        }
    }

    fn capacity(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.lock().cap().get())
            .sum()
    }

    /// Closes the displaced handle after unlocking: closing a written file can stall in a filter.
    fn insert_and_unlock(
        &self,
        mut handles: parking_lot::MutexGuard<'_, LruCache<u64, Arc<CachedReadHandle>>>,
        object_id: u64,
        file: Arc<CachedReadHandle>,
    ) {
        let evicted_lru = !handles.contains(&object_id) && handles.len() == handles.cap().get();
        let displaced = handles.push(object_id, file);
        drop(handles);
        drop(displaced);
        if evicted_lru {
            self.evictions.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn evict_under_pressure(&self) -> usize {
        let mut evicted = 0usize;
        for shard in &self.shards {
            let mut evicted_handles = Vec::new();
            let mut handles = shard.lock();
            if handles.is_empty() {
                continue;
            }
            let target = (handles.len() / 2).max(1);
            for _ in 0..target {
                if let Some((_object_id, file)) = handles.pop_lru() {
                    evicted_handles.push(file);
                    evicted += 1;
                } else {
                    break;
                }
            }
            drop(handles);
            drop(evicted_handles);
        }
        if evicted > 0 {
            self.evictions.fetch_add(evicted as u64, Ordering::Relaxed);
        }
        evicted
    }
}

#[derive(Debug, Default)]
#[cfg(test)]
struct PendingGroupedSync {
    object_ids: Mutex<HashSet<u64>>,
    directories: Mutex<HashSet<PathBuf>>,
}

#[cfg(test)]
#[repr(align(128))]
#[derive(Debug, Default)]
struct PayloadWriteCounters {
    temp_file_create_attempts: CachePaddedAtomicU64,
    unbuffered_write_attempts: CachePaddedAtomicU64,
    unbuffered_write_successes: CachePaddedAtomicU64,
    unbuffered_write_fallbacks: CachePaddedAtomicU64,
    active_staging_writes: CachePaddedAtomicU64,
    max_staging_writes: CachePaddedAtomicU64,
    staging_worker_starts: CachePaddedAtomicU64,
    staging_delay_ms: CachePaddedAtomicU64,
}

#[cfg(test)]
#[repr(align(128))]
#[derive(Debug, Default)]
struct PayloadReadCounters {
    // Counts all store path resolutions; read tests measure deltas after setup.
    payload_path_builds: CachePaddedAtomicU64,
    unbuffered_read_attempts: CachePaddedAtomicU64,
    unbuffered_read_successes: CachePaddedAtomicU64,
    unbuffered_read_fallbacks: CachePaddedAtomicU64,
}

#[repr(align(128))]
#[derive(Debug, Default)]
struct SyncBarrierCounters {
    per_put_file_sync_calls: CachePaddedAtomicU64,
    per_put_dir_sync_calls: CachePaddedAtomicU64,
    #[cfg(test)]
    grouped_file_sync_calls: CachePaddedAtomicU64,
    grouped_dir_sync_calls: CachePaddedAtomicU64,
}

#[repr(align(128))]
#[derive(Debug, Default)]
struct CachePaddedAtomicU64(AtomicU64);

impl CachePaddedAtomicU64 {
    fn new(value: u64) -> Self {
        Self(AtomicU64::new(value))
    }
}

impl Deref for CachePaddedAtomicU64 {
    type Target = AtomicU64;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl DerefMut for CachePaddedAtomicU64 {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SyncBarrierSnapshot {
    pub(crate) per_put_file_sync_calls: u64,
    pub(crate) per_put_dir_sync_calls: u64,
    pub(crate) grouped_file_sync_calls: u64,
    pub(crate) grouped_dir_sync_calls: u64,
    pub(crate) pending_grouped_file_syncs: usize,
    pub(crate) pending_grouped_dir_syncs: usize,
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct PayloadWriteSnapshot {
    unbuffered_write_attempts: u64,
    unbuffered_write_successes: u64,
    unbuffered_write_fallbacks: u64,
    max_staging_writes: u64,
    staging_worker_starts: u64,
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct PayloadReadSnapshot {
    payload_path_builds: u64,
    unbuffered_read_attempts: u64,
    unbuffered_read_successes: u64,
    unbuffered_read_fallbacks: u64,
}

#[cfg(test)]
struct TestStagingProbeGuard<'a> {
    counters: &'a PayloadWriteCounters,
}

#[cfg(test)]
impl Drop for TestStagingProbeGuard<'_> {
    fn drop(&mut self) {
        self.counters
            .active_staging_writes
            .fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
fn update_max_atomic(max: &AtomicU64, value: u64) {
    let mut current = max.load(Ordering::Relaxed);
    while value > current {
        match max.compare_exchange_weak(current, value, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(observed) => current = observed,
        }
    }
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReadHandleStats {
    hits: u64,
    misses: u64,
    evictions: u64,
    cached: usize,
}

fn read_fd_cache_capacity() -> usize {
    #[cfg(test)]
    {
        READ_FD_CACHE_MIN_CAPACITY
    }

    #[cfg(all(not(test), windows))]
    {
        READ_FD_CACHE_MAX_CAPACITY
    }

    #[cfg(all(not(test), not(windows)))]
    {
        read_fd_cache_capacity_for_limit(platform::open_file_descriptor_limit())
    }
}

#[cfg(any(test, not(windows)))]
fn read_fd_cache_capacity_for_limit(limit: Option<usize>) -> usize {
    let raw_capacity = match limit {
        Some(limit) => {
            let reserve = READ_FD_CACHE_RESERVED_MIN.max(limit / 4);
            limit.saturating_sub(reserve) / READ_FD_CACHE_FAMILIES
        }
        None => READ_FD_CACHE_MAX_CAPACITY,
    }
    .clamp(READ_FD_CACHE_MIN_CAPACITY, READ_FD_CACHE_MAX_CAPACITY);
    read_fd_cache_round_family_capacity(raw_capacity)
}

#[cfg(any(test, not(windows)))]
fn read_fd_cache_round_family_capacity(family_capacity: usize) -> usize {
    let shard_units = family_capacity / READ_FD_CACHE_SHARDS;
    shard_units.max(1) * READ_FD_CACHE_SHARDS
}

fn read_fd_cache_shard_cap(family_capacity: usize) -> NonZeroUsize {
    let capacity = family_capacity / READ_FD_CACHE_SHARDS;
    NonZeroUsize::new(capacity.max(1)).expect("read FD cache shard capacity must be non-zero")
}

fn read_fd_shard_idx(object_id: u64) -> usize {
    let shard_count = u64::try_from(READ_FD_CACHE_SHARDS).unwrap_or(u64::MAX);
    let shard = object_id % shard_count;
    usize::try_from(shard).unwrap_or(0)
}

fn batch_staging_concurrency(entry_count: usize, durable_sync: bool) -> usize {
    if durable_sync {
        1
    } else {
        entry_count.clamp(1, FAST_BATCH_STAGING_MAX_CONCURRENCY)
    }
}

// Intent paths retain UUIDs: `write_payload_intent` uses `File::create`,
// which truncates collisions rather than retrying with `create_new`.
fn next_batch_intent_token() -> String {
    let seq = BATCH_INTENT_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("{:016x}-{}", seq, Uuid::new_v4().simple())
}

fn remove_batch_payload_intent(path: &Path) {
    if path.as_os_str().is_empty() {
        return;
    }
    if let Err(error) = std::fs::remove_file(path)
        && error.kind() != io::ErrorKind::NotFound
    {
        warn!(
            path = %path.display(),
            error = ?error,
            "local payload runtime batch intent remove failed"
        );
    }
}

/// Appends lowercase hex of the lossy UTF-8 path, normalizing backslashes to slashes.
/// Invalid Unicode is replaced with U+FFFD; the original OS path bytes are not preserved.
fn write_batch_intent_path_hex(content: &mut String, path: &Path) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let path = path.to_string_lossy();
    content.reserve(path.len() * 2);
    for &byte in path.as_bytes() {
        let byte = if byte == b'\\' { b'/' } else { byte };
        content.push(char::from(HEX[usize::from(byte >> 4)]));
        content.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payload_read_stage_flushes_before_blocking_open_and_records_error() {
        use std::sync::mpsc;
        use std::time::Duration;

        #[derive(Clone, Default)]
        struct Output(Arc<Mutex<(Vec<u8>, usize)>>);
        impl io::Write for Output {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.0.lock().0.extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                self.0.lock().1 += 1;
                Ok(())
            }
        }

        let output = Output::default();
        let mut worker_output = output.clone();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            payload_read_stage_to(99, "descriptor_open", &mut worker_output, || {
                entered_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
                Err::<File, _>(io::Error::from(io::ErrorKind::NotFound))
            })
        });
        entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        {
            let recorded = output.0.lock();
            let begin = String::from_utf8_lossy(&recorded.0);
            assert!(begin.contains("object_id=99 thread_id=ThreadId("));
            assert!(begin.contains("stage=descriptor_open event=begin"));
            assert!(!begin.contains("event=end"));
            assert_eq!(recorded.1, 1);
        }
        release_tx.send(()).unwrap();
        assert_eq!(
            worker.join().unwrap().unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        let recorded = output.0.lock();
        let lines = String::from_utf8_lossy(&recorded.0);
        assert!(lines.contains("event=end status=error elapsed_us="));
        assert!(lines.contains("error_kind=NotFound"));
        assert_eq!(recorded.1, 2);
        let ids: Vec<_> = lines
            .lines()
            .map(|line| line.split_whitespace().nth(1).unwrap())
            .collect();
        assert_eq!(ids[0], ids[1]);
        drop(recorded);
        let mut success_output = Vec::new();
        assert_eq!(
            payload_read_stage_to(99, "buffered_read", &mut success_output, || Ok(7)).unwrap(),
            7
        );
        assert!(
            String::from_utf8(success_output)
                .unwrap()
                .contains("event=end status=ok elapsed_us=")
        );
    }

    #[test]
    fn batch_intent_path_hex_appends_and_normalizes_in_memory() {
        for (path, expected) in [
            ("", "prefix="),
            (r"a\b/c|é.tmp", "prefix=612f622f637cc3a92e746d70"),
            ("tmp/a/b.tmp", "prefix=746d702f612f622e746d70"),
            ("tmp/🦀.tmp", "prefix=746d702ff09fa6802e746d70"),
            (r"a\\b//c.tmp", "prefix=612f2f622f2f632e746d70"),
        ] {
            let mut content = String::from("prefix=");
            write_batch_intent_path_hex(&mut content, Path::new(path));
            assert_eq!(content, expected, "{path}");
        }
    }

    #[test]
    fn batch_intent_path_hex_preserves_serialized_bytes() {
        let temp = studiofs_test_support::workspace_target_tempdir("sfs779-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout.clone()).unwrap();
        for (path, expected_hex) in [
            ("tmp/a|b.tmp", "746d702f617c622e746d70"),
            ("tmp/é雪.tmp", "746d702fc3a9e99baa2e746d70"),
            (r"tmp\a\b.tmp", "746d702f612f622e746d70"),
        ] {
            let staged = StagedBatchPayload {
                entry: PayloadBatchEntry {
                    object_id: 42,
                    data: b"",
                },
                payload_path: layout.runtime_root.join(path),
                payload_dir: layout.runtime_root.clone(),
                temp_path: layout.runtime_root.join(path),
                read_handle: None,
            };
            let intent = store.write_batch_payload_intent(&[staged], false).unwrap();
            let expected = format!(
                "version=1\nphase=committing\nobject=42|temp_hex={expected_hex}|final_hex={expected_hex}\n"
            );
            let actual = std::fs::read_to_string(&intent).unwrap();
            assert_eq!(actual, expected, "intent serialization mismatch for {path}");
        }
    }

    #[test]
    fn sfs754_batch_removal_logs_each_failed_object_with_path_and_os_error() {
        let temp = studiofs_test_support::workspace_target_tempdir("sfs754-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout.clone()).unwrap();
        for object_id in [90, 91] {
            // A directory at the file path makes unlink fail on every supported OS.
            std::fs::create_dir_all(layout.payload_object_path(object_id)).unwrap();
        }
        store.put(93, b"removed").unwrap();
        let log_path = temp.path().join("removal.log");
        // Dispatch::new registers globally without setting a default; keep two dispatches alive
        // so tracing-core 0.1.36 skips its single-dispatch callsite-interest optimization.
        let _no_subscriber = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(Arc::new(File::create(&log_path).unwrap()))
            .finish();

        let dispatch = tracing::Dispatch::new(subscriber);
        // Register the shared warning from a thread without the capturing subscriber first.
        std::thread::scope(|scope| {
            scope
                .spawn(|| assert!(store.remove(90).is_err()))
                .join()
                .unwrap();
        });
        let result =
            tracing::dispatcher::with_default(&dispatch, || store.remove_batch(&[90, 91, 92, 93]));
        assert!(matches!(result, Err(FilePayloadStoreError::Io(_))));
        assert!(!layout.payload_object_path(93).exists());
        let log = std::fs::read_to_string(log_path).unwrap();
        assert_eq!(log.lines().count(), 2, "{log}");
        for object_id in [90, 91] {
            let path = layout.payload_object_path(object_id);
            let error = std::fs::remove_file(&path).unwrap_err();
            let line = log
                .lines()
                .find(|line| line.contains(&format!("object_id={object_id}")))
                .unwrap();
            assert!(line.contains(&format!("path={}", path.display())), "{line}");
            assert!(line.contains(&format!("error={error:?}")), "{line}");
            assert!(line.contains("WARN"), "{line}");
        }
    }

    #[test]
    fn sfs754_put_intent_path_error_cleans_uncommitted_staging() {
        let temp = studiofs_test_support::workspace_target_tempdir("sfs754-");
        let mut layout = LocalPayloadLayout::from_cache_root(temp.path().join("runtime"));
        layout.tmp_dir = temp.path().join("outside-runtime");
        let store = FilePayloadStore::open(layout.clone()).unwrap();

        assert!(store.put(90, b"uncommitted").is_err());
        assert!(!layout.payload_object_path(90).exists());
        assert!(
            std::fs::read_dir(&layout.tmp_dir)
                .unwrap()
                .all(|entry| entry.unwrap().path().is_dir()),
            "intent serialization failure left an uncommitted staged payload"
        );
    }

    #[test]
    fn write_and_cold_reopen_roundtrip() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout.clone()).unwrap();
        store.put(42, b"payload").unwrap();
        drop(store);

        let reopened = FilePayloadStore::open(layout).unwrap();
        assert_eq!(reopened.get(42).unwrap().as_ref(), b"payload");
    }

    #[test]
    fn payload_store_uses_one_shared_state_arc() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout).unwrap();

        assert_eq!(store.shared_state_arc_count_for_test(), 1);
    }

    #[test]
    fn payload_store_shared_state_count_reflects_live_store_clones() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout).unwrap();
        let _clone = store.clone();

        assert_eq!(store.shared_state_arc_count_for_test(), 2);
    }

    #[test]
    fn hot_atomic_counter_groups_are_cache_line_aligned() {
        assert!(std::mem::align_of::<ReadHandleCache>() >= 128);
        assert!(std::mem::align_of::<PayloadWriteCounters>() >= 128);
        assert!(std::mem::align_of::<PayloadReadCounters>() >= 128);
        assert!(std::mem::align_of::<SyncBarrierCounters>() >= 128);
        assert_eq!(std::mem::align_of::<CachePaddedAtomicU64>(), 128);
        assert_eq!(std::mem::size_of::<CachePaddedAtomicU64>(), 128);
    }

    #[test]
    fn cache_padded_atomic_allows_exclusive_mutable_access() {
        let mut counter = CachePaddedAtomicU64::new(7);

        *counter.get_mut() = 11;

        assert_eq!(counter.load(Ordering::Relaxed), 11);
    }

    #[test]
    fn read_fd_cache_capacity_leaves_reserved_descriptors_at_default_unix_limit() {
        let capacity = read_fd_cache_capacity_for_limit(Some(1024));

        assert!(capacity <= 768);
        assert_eq!(capacity % READ_FD_CACHE_SHARDS, 0);
    }

    #[test]
    fn read_fd_cache_capacity_caps_high_limits() {
        assert_eq!(
            read_fd_cache_capacity_for_limit(Some(65_536)),
            READ_FD_CACHE_MAX_CAPACITY
        );
    }

    #[test]
    fn read_fd_cache_capacity_keeps_minimum_for_low_limits() {
        assert_eq!(
            read_fd_cache_capacity_for_limit(Some(64)),
            READ_FD_CACHE_MIN_CAPACITY
        );
    }

    #[test]
    fn unbuffered_fast_mode_roundtrips_aligned_payload() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open_with_sync_and_write_mode(
            layout,
            LocalPayloadSyncMode::Fast,
            LocalPayloadWriteMode::UnbufferedFast,
        )
        .unwrap();
        let payload = vec![0xAB; 4096];

        store.put(4200, &payload).unwrap();

        assert_eq!(store.get(4200).unwrap().as_ref(), payload.as_slice());
        let writes = store.write_mode_snapshot();
        if cfg!(windows) {
            assert_eq!(writes.unbuffered_write_attempts, 1);
            assert_eq!(
                writes.unbuffered_write_successes + writes.unbuffered_write_fallbacks,
                1
            );
        } else {
            assert_eq!(writes.unbuffered_write_attempts, 0);
            assert_eq!(writes.unbuffered_write_fallbacks, 1);
        }
    }

    #[test]
    fn unbuffered_fast_mode_falls_back_for_unaligned_payload() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open_with_sync_and_write_mode(
            layout,
            LocalPayloadSyncMode::Fast,
            LocalPayloadWriteMode::UnbufferedFast,
        )
        .unwrap();

        store.put(4201, b"payload").unwrap();

        assert_eq!(store.get(4201).unwrap().as_ref(), b"payload");
        let writes = store.write_mode_snapshot();
        assert_eq!(writes.unbuffered_write_attempts, 0);
        assert_eq!(writes.unbuffered_write_successes, 0);
        assert_eq!(writes.unbuffered_write_fallbacks, 1);
    }

    #[test]
    fn default_mount_write_mode_keeps_payload_writes_cacheable() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open_with_sync_and_write_mode(
            layout,
            LocalPayloadSyncMode::Fast,
            LocalPayloadWriteMode::default_for_mount_path(),
        )
        .unwrap();
        let payload = vec![0xAB; 4096];

        store.put(4298, &payload).unwrap();

        assert_eq!(store.get(4298).unwrap().as_ref(), payload.as_slice());
        let writes = store.write_mode_snapshot();
        assert_eq!(writes.unbuffered_write_attempts, 0);
        assert_eq!(writes.unbuffered_write_successes, 0);
        assert_eq!(writes.unbuffered_write_fallbacks, 0);
    }

    #[test]
    fn default_mount_read_mode_avoids_duplicate_page_cache() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open_with_sync_and_write_mode(
            layout,
            LocalPayloadSyncMode::Fast,
            LocalPayloadWriteMode::Buffered,
        )
        .unwrap();
        let payload = vec![0xCD; 4096];

        store.put(4299, &payload).unwrap();

        let mut out = vec![0_u8; 4096];
        assert_eq!(store.read_into(4299, 0, &mut out), Some(4096));
        assert_eq!(out, payload);
        #[cfg(windows)]
        {
            // Documented SFS-1022 trade-off: the retained buffered writer serves reads
            // until it leaves the cache, because changing its mode needs a new open.
            assert_eq!(store.read_mode_snapshot().unbuffered_read_attempts, 0);
            store.invalidate_cached_read_handle(4299);
            out.fill(0);
            assert_eq!(store.read_into(4299, 0, &mut out), Some(4096));
            assert_eq!(out, payload);
        }
        let reads = store.read_mode_snapshot();
        if cfg!(any(target_os = "macos", windows)) {
            assert_eq!(reads.unbuffered_read_attempts, 1);
            assert_eq!(reads.unbuffered_read_successes, 1);
            assert_eq!(reads.unbuffered_read_fallbacks, 0);
        } else {
            assert_eq!(reads.unbuffered_read_attempts, 0);
            assert_eq!(reads.unbuffered_read_successes, 0);
            assert_eq!(reads.unbuffered_read_fallbacks, 0);
        }
    }

    #[test]
    fn unbuffered_read_mode_roundtrips_aligned_read_into() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open_with_modes(
            layout,
            LocalPayloadSyncMode::Fast,
            LocalPayloadWriteMode::Buffered,
            LocalPayloadReadMode::Unbuffered,
        )
        .unwrap();
        let payload = vec![0xCD; 4096];

        store.put(4300, &payload).unwrap();
        store.invalidate_cached_read_handle(4300);

        let mut out = vec![0_u8; 4096];
        assert_eq!(store.read_into(4300, 0, &mut out), Some(4096));
        assert_eq!(out, payload);
        let reads = store.read_mode_snapshot();
        if cfg!(any(windows, target_os = "macos")) {
            assert_eq!(reads.unbuffered_read_attempts, 1);
            assert_eq!(
                reads.unbuffered_read_successes + reads.unbuffered_read_fallbacks,
                1
            );
        } else {
            assert_eq!(reads.unbuffered_read_attempts, 0);
            assert_eq!(reads.unbuffered_read_fallbacks, 1);
        }
    }

    #[cfg(windows)]
    #[test]
    fn staged_writer_handle_serves_single_and_batch_reads_without_cold_open() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let store =
            FilePayloadStore::open(LocalPayloadLayout::from_cache_root(temp.path())).unwrap();
        let old_payload = vec![0xAB; 4096];
        store.put(4304, &old_payload).unwrap();

        let mut out = vec![0; old_payload.len()];
        assert_eq!(store.read_into(4304, 0, &mut out), Some(out.len()));
        assert_eq!(out, old_payload);
        assert_eq!(store.read_handle_stats().misses, 0);

        store
            .put_batch(&[
                PayloadBatchEntry {
                    object_id: 4305,
                    data: b"batch-one",
                },
                PayloadBatchEntry {
                    object_id: 4306,
                    data: b"batch-two",
                },
            ])
            .unwrap()
            .complete();
        for (object_id, expected) in [(4305, b"batch-one"), (4306, b"batch-two")] {
            let mut bytes = vec![0; expected.len()];
            assert_eq!(store.read_into(object_id, 0, &mut bytes), Some(bytes.len()));
            assert_eq!(bytes, expected);
        }
        assert_eq!(store.read_handle_stats().misses, 0);
        store
            .cached_read_handle_from_cache(
                4304,
                &store.shared.buffered_read_fallback_handles,
                |_this, path| {
                    platform::open_read_only(path).map(|file| (file, PayloadFileIoMode::Buffered))
                },
            )
            .unwrap();
        let misses_before_fallback_eviction = store.read_handle_stats().misses;
        store
            .shared
            .buffered_read_fallback_handles
            .evict_under_pressure();
        out.fill(0);
        assert_eq!(store.read_into(4304, 0, &mut out), Some(out.len()));
        assert_eq!(out, old_payload);
        assert_eq!(
            store.read_handle_stats().misses,
            misses_before_fallback_eviction
        );

        let old_handle = store.cached_buffered_read_fallback_handle(4304).unwrap();
        store.put(4304, b"new").unwrap();
        let mut old_bytes = vec![0; old_payload.len()];
        platform::pread(old_handle.as_ref(), &mut old_bytes, 0).unwrap();
        assert_eq!(old_bytes, old_payload);
        let mut new_bytes = [0; 3];
        assert_eq!(store.read_into(4304, 0, &mut new_bytes), Some(3));
        assert_eq!(&new_bytes, b"new");
        assert_eq!(
            store.read_handle_stats().misses,
            misses_before_fallback_eviction
        );
    }

    #[cfg(windows)]
    #[test]
    fn staged_install_replaces_stale_handle_cached_by_racing_reader() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let store =
            FilePayloadStore::open(LocalPayloadLayout::from_cache_root(temp.path())).unwrap();
        store.put(4310, b"old").unwrap();
        let stale = store.cached_read_handle(4310).unwrap();
        store.put(4310, b"new").unwrap();
        let staged = store.cached_read_handle(4310).unwrap();

        // A reader that opened the old file can insert between commit invalidation and install.
        store.invalidate_cached_read_handle(4310);
        store.shared.read_handles.shards[read_fd_shard_idx(4310)]
            .lock()
            .put(4310, stale);
        store.install_staged_read_handle(4310, Some(staged));

        let mut out = [0; 3];
        assert_eq!(store.read_into(4310, 0, &mut out), Some(3));
        assert_eq!(&out, b"new");
    }

    #[cfg(windows)]
    #[test]
    fn batch_staging_retains_at_most_read_cache_capacity_handles() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout.clone()).unwrap();
        let count = store.read_handle_family_capacity_for_test() + 4;
        let prepared: Vec<_> = (0..count)
            .map(|index| {
                let object_id = u64::try_from(index).unwrap();
                let payload_path = layout.payload_object_path(object_id);
                let payload_dir = payload_path.parent().unwrap().to_path_buf();
                std::fs::create_dir_all(&payload_dir).unwrap();
                PreparedBatchPayload {
                    entry: PayloadBatchEntry {
                        object_id,
                        data: b"x",
                    },
                    payload_path,
                    payload_dir,
                }
            })
            .collect();

        let unretained = store
            .stage_one_batch_payload(&prepared[0], false, false)
            .unwrap();
        assert!(unretained.read_handle.is_none());
        drop(unretained);

        let staged = store.stage_batch_payloads(&prepared, false).unwrap();
        let retained_from = count - store.read_handle_family_capacity_for_test();
        assert!(
            staged[..retained_from]
                .iter()
                .all(|entry| entry.read_handle.is_none())
        );
        assert!(
            staged[retained_from..]
                .iter()
                .all(|entry| entry.read_handle.is_some())
        );
        drop(staged);
    }

    #[cfg(windows)]
    #[tokio::test(flavor = "current_thread")]
    async fn windows_read_advice_does_not_read_large_payload_on_executor() {
        use std::io::Seek;

        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open_with_modes(
            layout.clone(),
            LocalPayloadSyncMode::Fast,
            LocalPayloadWriteMode::Buffered,
            LocalPayloadReadMode::Buffered,
        )
        .unwrap();
        store.put(748, b"payload").unwrap();
        let path = layout.payload_object_path(748);
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(64 * 1024 * 1024)
            .unwrap();
        // The retained writer's cursor sits after the write; observe a fresh read handle.
        store.invalidate_cached_read_handle(748);
        let file = store.cached_read_handle(748).unwrap();
        let mut cursor = &file.file;
        assert_eq!(cursor.stream_position().unwrap(), 0);

        store.advise_will_need(748);

        // Windows seek_read moves the cursor to the end of each actual read.
        assert_eq!(
            cursor.stream_position().unwrap(),
            0,
            "read advice must not synchronously read payload bytes on the executor"
        );
        store.invalidate_cached_read_handle(748);
        store.advise_will_need(748);
        assert_eq!(
            store.read_handle_stats().misses,
            1,
            "advice must not open a payload"
        );
    }

    // Windows and macOS read unbuffered; other platforms use buffered fallback.
    #[cfg(any(windows, target_os = "macos"))]
    #[test]
    fn unbuffered_reads_through_clones_overlap_at_platform_read() {
        use std::sync::mpsc;
        use std::time::Duration;

        let len = platform::MINIMUM_UNBUFFERED_ALIGNMENT.max(3);
        let payload: Vec<u8> = (0..2 * len).map(|i| i as u8).collect();
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open_with_modes(
            layout,
            LocalPayloadSyncMode::Fast,
            LocalPayloadWriteMode::Buffered,
            LocalPayloadReadMode::Unbuffered,
        )
        .unwrap();
        store.put(4300, &payload).unwrap();
        store.invalidate_cached_read_handle(4300);
        let (entered_tx, entered_rx) = mpsc::channel();

        std::thread::scope(|scope| {
            let mut releases = Vec::new();
            for offset in [0, len] {
                let store = store.clone();
                let entered = entered_tx.clone();
                let (release_tx, release_rx) = mpsc::channel();
                releases.push(release_tx);
                let expected = &payload[offset..offset + len];
                scope.spawn(move || {
                    platform::PREAD_TEST_GATE.with(|gate| {
                        *gate.borrow_mut() = Some((entered, release_rx));
                    });
                    let mut out = vec![0; len];
                    assert_eq!(store.read_into(4300, offset, &mut out), Some(len));
                    assert_eq!(out, expected);
                });
            }
            let first = entered_rx.recv_timeout(Duration::from_secs(5));
            let second = entered_rx.recv_timeout(Duration::from_secs(5));
            // Release even on failure; the scope joins all readers.
            for release in releases {
                let _ = release.send(());
            }
            assert!(
                first.is_ok() && second.is_ok(),
                "both reads must enter pread before either returns"
            );
        });
        let reads = store.read_mode_snapshot();
        assert_eq!(reads.unbuffered_read_successes, 2);
        assert_eq!(reads.unbuffered_read_fallbacks, 0);
    }

    #[cfg(windows)]
    #[test]
    fn unbuffered_read_pool_drops_oversized_scratch_buffers() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open_with_modes(
            layout,
            LocalPayloadSyncMode::Fast,
            LocalPayloadWriteMode::Buffered,
            LocalPayloadReadMode::Unbuffered,
        )
        .unwrap();
        let large = MAX_RETAINED_UNBUFFERED_READ_BUFFER_BYTES + 4096;
        store.put(4302, &vec![0xAB; large]).unwrap();
        store.invalidate_cached_read_handle(4302);
        // Offset the destination by one byte so the read must use pooled scratch.
        let mut backing = vec![0_u8; large + 1];

        assert_eq!(store.read_into(4302, 0, &mut backing[1..]), Some(large));
        assert!(store.shared.unbuffered_read_scratch.lock().is_empty());

        assert_eq!(store.read_into(4302, 0, &mut backing[1..4097]), Some(4096));
        {
            let pool = store.shared.unbuffered_read_scratch.lock();
            assert_eq!(pool.len(), 1);
            assert!(pool[0].retained_bytes() <= MAX_RETAINED_UNBUFFERED_READ_BUFFER_BYTES);
        }
        assert_eq!(store.read_mode_snapshot().unbuffered_read_successes, 2);
    }

    #[cfg(windows)]
    #[test]
    fn aligned_unbuffered_reads_leave_pooled_scratch_available() {
        use std::sync::mpsc;
        use std::time::Duration;

        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open_with_modes(
            layout,
            LocalPayloadSyncMode::Fast,
            LocalPayloadWriteMode::Buffered,
            LocalPayloadReadMode::Unbuffered,
        )
        .unwrap();
        store.put(4303, &[0xCD; 4096]).unwrap();
        store.invalidate_cached_read_handle(4303);
        let mut backing = vec![0_u8; 2 * 4096 + 1];
        let base = backing.as_ptr() as usize;
        let aligned = base.next_multiple_of(4096) - base;
        // Seed the pool through an unaligned destination.
        let unaligned = if aligned == 0 { 1 } else { 0 };
        assert_eq!(
            store.read_into(4303, 0, &mut backing[unaligned..unaligned + 4096]),
            Some(4096)
        );
        assert_eq!(store.shared.unbuffered_read_scratch.lock().len(), 1);

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        std::thread::scope(|scope| {
            let store = &store;
            let out = &mut backing[aligned..aligned + 4096];
            let reader = scope.spawn(move || {
                platform::PREAD_TEST_GATE.with(|gate| {
                    *gate.borrow_mut() = Some((entered_tx, release_rx));
                });
                store.read_into(4303, 0, out)
            });
            let entered = entered_rx.recv_timeout(Duration::from_secs(5));
            let pooled = store.shared.unbuffered_read_scratch.lock().len();
            let _ = release_tx.send(());
            assert!(entered.is_ok(), "aligned read must reach the platform read");
            assert_eq!(pooled, 1, "aligned reads must not borrow pooled scratch");
            assert_eq!(reader.join().unwrap(), Some(4096));
        });
    }

    #[test]
    fn unbuffered_read_mode_handles_platform_alignment_rules() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open_with_modes(
            layout,
            LocalPayloadSyncMode::Fast,
            LocalPayloadWriteMode::Buffered,
            LocalPayloadReadMode::Unbuffered,
        )
        .unwrap();

        store.put(4301, b"abcdef").unwrap();
        store.invalidate_cached_read_handle(4301);

        let mut out = [0_u8; 3];
        assert_eq!(store.read_into(4301, 1, &mut out), Some(3));
        assert_eq!(&out, b"bcd");
        let reads = store.read_mode_snapshot();
        if cfg!(target_os = "macos") {
            assert_eq!(reads.unbuffered_read_attempts, 1);
            assert_eq!(reads.unbuffered_read_successes, 1);
            assert_eq!(reads.unbuffered_read_fallbacks, 0);
        } else {
            assert_eq!(reads.unbuffered_read_attempts, 0);
            assert_eq!(reads.unbuffered_read_successes, 0);
            assert_eq!(reads.unbuffered_read_fallbacks, 1);
            assert_eq!(
                store.read_handle_stats().cached,
                1,
                "unaligned fallback should cache a separate buffered read handle"
            );
        }
        let paths_after_miss = store.read_mode_snapshot().payload_path_builds;
        assert_eq!(store.read_into(4301, 1, &mut out), Some(3));
        assert_eq!(
            store.read_mode_snapshot().payload_path_builds,
            paths_after_miss
        );
    }

    #[cfg(windows)]
    #[test]
    fn unbuffered_alignment_is_discovered_once_per_cached_handle() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open_with_modes(
            layout,
            LocalPayloadSyncMode::Fast,
            LocalPayloadWriteMode::Buffered,
            LocalPayloadReadMode::Unbuffered,
        )
        .unwrap();
        store.put(4302, &vec![b'x'; 8192]).unwrap();
        store.invalidate_cached_read_handle(4302);
        let cloned_store = store.clone();
        let handle = store.cached_read_handle(4302).unwrap();
        let mut out = vec![0; 4096];

        assert_eq!(store.read_into(4302, 0, &mut out), Some(out.len()));
        assert_eq!(cloned_store.read_into(4302, 0, &mut out), Some(out.len()));
        assert_eq!(handle.alignment_discoveries.load(Ordering::Relaxed), 1);
    }

    #[cfg(windows)]
    #[test]
    fn unbuffered_write_alignment_mismatch_cleans_up_temp_file_before_fallback() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open_with_modes(
            layout,
            LocalPayloadSyncMode::Fast,
            LocalPayloadWriteMode::UnbufferedFast,
            LocalPayloadReadMode::Buffered,
        )
        .unwrap();
        *store.shared.unbuffered_write_alignment_override.lock() = Some(8192);
        let mut scratch = platform::UnbufferedWriteBuffer::new();
        let create_attempts = store
            .shared
            .write_counters
            .temp_file_create_attempts
            .load(Ordering::Relaxed);
        let unbuffered_write_attempts = store
            .shared
            .write_counters
            .unbuffered_write_attempts
            .load(Ordering::Relaxed);
        let files_before = std::fs::read_dir(&store.layout.tmp_dir).unwrap().count();

        assert!(
            store
                .try_write_temp_payload_file_unbuffered(
                    &store.layout.tmp_dir,
                    4303,
                    &vec![b'x'; 4096],
                    false,
                    &mut scratch,
                )
                .unwrap()
                .is_none()
        );
        assert_eq!(
            store
                .shared
                .write_counters
                .temp_file_create_attempts
                .load(Ordering::Relaxed),
            create_attempts + 1
        );
        assert_eq!(
            store
                .shared
                .write_counters
                .unbuffered_write_attempts
                .load(Ordering::Relaxed),
            unbuffered_write_attempts
        );
        assert_eq!(
            std::fs::read_dir(&store.layout.tmp_dir).unwrap().count(),
            files_before
        );
    }

    #[test]
    fn read_into_supports_partial_ranges() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout).unwrap();
        store.put(7, b"abcdef").unwrap();

        let mut out = [0_u8; 3];
        assert_eq!(store.read_into(7, 2, &mut out), Some(3));
        assert_eq!(&out, b"cde");
        assert_eq!(store.read_into(7, 99, &mut out), Some(0));
    }

    #[test]
    fn staged_temp_file_does_not_override_committed_payload_without_rename() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout.clone()).unwrap();
        store.put(9001, b"committed").unwrap();

        // Simulate a crash after temp-file fsync but before atomic rename.
        let (mut temp_file, temp_path) = store.create_temp_file(&layout.tmp_dir, 9001).unwrap();
        platform::write_all(&mut temp_file, b"staged-new-value").unwrap();
        platform::sync_data(&temp_file).unwrap();
        drop(temp_file);
        drop(store);

        let reopened = FilePayloadStore::open(layout).unwrap();
        assert_eq!(reopened.get(9001).unwrap().as_ref(), b"committed");
        assert!(temp_path.exists());
    }

    #[test]
    fn temp_file_name_uses_process_id_and_monotonic_sequence() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout.clone()).unwrap();
        let (_, first_path) = store.create_temp_file(&layout.tmp_dir, 9001).unwrap();
        let (_, second_path) = store.create_temp_file(&layout.tmp_dir, 9001).unwrap();
        let prefix = format!("{:016x}-{:08x}-", 9001, std::process::id());
        let parse_sequence = |path: &Path| {
            let name = path.file_name().unwrap().to_str().unwrap();
            let sequence = name
                .strip_prefix(&prefix)
                .unwrap()
                .strip_suffix(TEMP_FILE_SUFFIX)
                .unwrap();
            u64::from_str_radix(sequence, 16).unwrap()
        };

        assert!(parse_sequence(&second_path) > parse_sequence(&first_path));
    }

    #[test]
    fn temp_file_creation_retries_collisions_without_replacing_existing_file() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout.clone()).unwrap();
        let mut attempts = 0;
        let mut collided_path = PathBuf::new();
        let (file, path) = store
            .create_temp_file_with_opener(&layout.tmp_dir, 9001, |candidate| {
                attempts += 1;
                if attempts == 1 {
                    collided_path = candidate.to_path_buf();
                    let mut collision = platform::create_new_buffered_write(candidate)?;
                    platform::write_all(&mut collision, b"occupied")?;
                    drop(collision);
                }
                platform::create_new_buffered_write(candidate)
            })
            .unwrap();
        drop(file);

        assert_eq!(attempts, 2);
        assert_ne!(path, collided_path);
        assert_eq!(std::fs::read(collided_path).unwrap(), b"occupied");
    }

    #[test]
    fn temp_file_creation_exhaustion_reports_error_after_all_attempts() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout.clone()).unwrap();
        let mut attempts = 0;
        let error = store
            .create_temp_file_with_opener(&layout.tmp_dir, 9001, |_| {
                attempts += 1;
                Err(io::Error::from(io::ErrorKind::AlreadyExists))
            })
            .unwrap_err();

        assert_eq!(attempts, TEMP_FILE_CREATE_ATTEMPTS);
        assert!(matches!(
            error,
            FilePayloadStoreError::TempFileCreateExhausted {
                object_id: 9001,
                ..
            }
        ));
    }

    #[test]
    fn temp_file_creation_fails_fast_on_non_collision_error() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout.clone()).unwrap();
        let mut attempts = 0;
        let error = store
            .create_temp_file_with_opener(&layout.tmp_dir, 9001, |_| {
                attempts += 1;
                Err(io::Error::from(io::ErrorKind::PermissionDenied))
            })
            .unwrap_err();

        assert_eq!(attempts, 1);
        assert!(matches!(
            error,
            FilePayloadStoreError::Io(error)
                if error.kind() == io::ErrorKind::PermissionDenied
        ));
    }

    #[test]
    fn concurrent_temp_file_creation_uses_distinct_paths() {
        const THREAD_COUNT: usize = 8;

        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout.clone()).unwrap();
        let barrier = std::sync::Barrier::new(THREAD_COUNT);
        let created = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..THREAD_COUNT)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        store.create_temp_file(&layout.tmp_dir, 9001).unwrap()
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect::<Vec<_>>()
        });
        let unique_paths: HashSet<_> = created.iter().map(|(_, path)| path).collect();

        assert_eq!(unique_paths.len(), THREAD_COUNT);
        assert!(created.iter().all(|(_, path)| path.exists()));
    }

    #[test]
    fn hot_read_into_reuses_cached_descriptors() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open_with_modes(
            layout,
            LocalPayloadSyncMode::Durable,
            LocalPayloadWriteMode::Buffered,
            LocalPayloadReadMode::Buffered,
        )
        .unwrap();
        store.put(700, b"abcdef").unwrap();
        let paths_before = store.read_mode_snapshot().payload_path_builds;

        let mut out = [0_u8; 3];
        assert_eq!(store.read_into(700, 0, &mut out), Some(3));
        assert_eq!(&out, b"abc");
        assert_eq!(
            store.read_mode_snapshot().payload_path_builds,
            paths_before + u64::from(!cfg!(windows))
        );
        assert_eq!(store.read_into(700, 1, &mut out), Some(3));
        assert_eq!(&out, b"bcd");
        assert_eq!(store.read_into(700, 2, &mut out), Some(3));
        assert_eq!(&out, b"cde");
        assert_eq!(store.get(700).unwrap().as_ref(), b"abcdef");
        store.advise_will_need(700);
        assert_eq!(
            store.read_mode_snapshot().payload_path_builds,
            paths_before + u64::from(!cfg!(windows))
        );

        let stats = store.read_handle_stats();
        assert_eq!(stats.misses, u64::from(!cfg!(windows)));
        assert!(
            stats.hits >= 2,
            "expected repeated reads to hit descriptor cache"
        );
        assert_eq!(stats.cached, 1);
    }

    #[test]
    fn buffered_fallback_reads_payload() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout).unwrap();
        store.put(702, b"payload").unwrap();
        let paths_before = store.read_mode_snapshot().payload_path_builds;
        let mut out = [0_u8; 4];

        assert_eq!(
            store.read_into_buffered_fallback(702, 0, 0, &mut out),
            Some(4)
        );
        assert_eq!(&out, b"payl");
        assert_eq!(
            store.read_mode_snapshot().payload_path_builds,
            paths_before + u64::from(!cfg!(windows))
        );
        assert_eq!(
            store.read_into_buffered_fallback(702, 1, 1, &mut out),
            Some(4)
        );
        assert_eq!(&out, b"aylo");
        assert_eq!(
            store.read_mode_snapshot().payload_path_builds,
            paths_before + u64::from(!cfg!(windows))
        );
    }

    #[test]
    fn unbuffered_get_reuses_cached_handle_without_building_paths() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let store = FilePayloadStore::open_with_modes(
            LocalPayloadLayout::from_cache_root(temp.path()),
            LocalPayloadSyncMode::Fast,
            LocalPayloadWriteMode::Buffered,
            LocalPayloadReadMode::Unbuffered,
        )
        .unwrap();
        store.put(703, b"payload").unwrap();
        let paths_before = store.read_mode_snapshot().payload_path_builds;
        assert_eq!(store.get(703).unwrap().as_ref(), b"payload");
        assert_eq!(store.get(703).unwrap().as_ref(), b"payload");
        assert_eq!(
            store.read_mode_snapshot().payload_path_builds,
            paths_before + u64::from(!cfg!(windows))
        );
        assert_eq!(store.read_handle_stats().cached, 1);
        #[cfg(target_os = "macos")]
        assert!(
            store.shared.read_handles.shards[read_fd_shard_idx(703)]
                .lock()
                .contains(&703)
        );
        store.put(703, b"new").unwrap();
        assert_eq!(store.get(703).unwrap().as_ref(), b"new");
        store.remove(703).unwrap();
        assert_eq!(store.read_handle_stats().cached, 0);
        assert!(store.get(703).is_none());
    }

    #[test]
    fn sfs1202_open_crossing_remove_cannot_repopulate_either_cache() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let store =
            FilePayloadStore::open(LocalPayloadLayout::from_cache_root(temp.path())).unwrap();
        for cache in [
            &store.shared.read_handles,
            &store.shared.buffered_read_fallback_handles,
        ] {
            store.put(7, b"old").unwrap();
            store.invalidate_cached_read_handle(7);
            let opened = store
                .cached_read_handle_from_cache(7, cache, |this, path| {
                    let file = platform::open_read_only(path)?;
                    this.remove(7).unwrap();
                    Ok((file, PayloadFileIoMode::Buffered))
                })
                .unwrap();
            drop(opened);
            assert!(
                store
                    .cached_read_handle_from_cache(7, cache, |this, path| this.open_for_read(path))
                    .is_err()
            );
        }
    }

    #[test]
    fn sfs1202_fallback_open_crossing_rewrite_reads_replacement_on_next_miss() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let store =
            FilePayloadStore::open(LocalPayloadLayout::from_cache_root(temp.path())).unwrap();
        store.put(7, b"old").unwrap();
        let cache = &store.shared.buffered_read_fallback_handles;
        let opened = store
            .cached_read_handle_from_cache(7, cache, |this, path| {
                let file = platform::open_read_only(path)?;
                this.put(7, b"replacement").unwrap();
                Ok((file, PayloadFileIoMode::Buffered))
            })
            .unwrap();
        drop(opened);
        let next = store
            .cached_read_handle_from_cache(7, cache, |_, path| {
                Ok((platform::open_read_only(path)?, PayloadFileIoMode::Buffered))
            })
            .unwrap();
        assert_eq!(next.file.metadata().unwrap().len(), 11);
    }

    #[test]
    fn sfs1202_sequential_cleanup() {
        assert_partial_write_cleanup(LocalPayloadSyncMode::Durable);
    }

    #[test]
    fn sfs1202_parallel_cleanup() {
        assert_partial_write_cleanup(LocalPayloadSyncMode::Fast);
    }

    fn assert_partial_write_cleanup(mode: LocalPayloadSyncMode) {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open_with_sync_mode(layout.clone(), mode).unwrap();
        let entries: Vec<_> = (0..=FAST_BATCH_STAGING_MAX_CONCURRENCY as u64)
            .map(|object_id| PayloadBatchEntry {
                object_id,
                data: b"abc",
            })
            .collect();
        *store.shared.fail_partial_write.lock() = Some(entries.last().unwrap().object_id);
        assert!(
            matches!(store.put_batch(&entries), Err(FilePayloadStoreError::Io(e)) if e.kind()==io::ErrorKind::StorageFull)
        );
        for dir in std::iter::once(layout.tmp_dir.clone()).chain(entries.iter().map(|e| {
            layout
                .payload_object_path(e.object_id)
                .parent()
                .unwrap()
                .to_owned()
        })) {
            assert!(
                std::fs::read_dir(&dir).unwrap().all(|e| !e
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .ends_with(".tmp")),
                "leaked temp in {dir:?}"
            );
        }
    }

    #[test]
    fn overwrite_invalidates_cached_descriptor() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout).unwrap();
        store.put(1337, b"old").unwrap();

        let mut out = [0_u8; 3];
        assert_eq!(store.read_into(1337, 0, &mut out), Some(3));
        assert_eq!(&out, b"old");

        store.put(1337, b"new").unwrap();
        assert_eq!(store.read_into(1337, 0, &mut out), Some(3));
        assert_eq!(&out, b"new");
    }

    #[test]
    fn remove_invalidates_cached_descriptor() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout).unwrap();
        store.put(1338, b"old").unwrap();

        let mut out = [0_u8; 3];
        assert_eq!(store.read_into(1338, 0, &mut out), Some(3));
        assert_eq!(&out, b"old");

        store.remove(1338).unwrap();
        assert!(store.get(1338).is_none());

        store.put(1338, b"new").unwrap();
        assert_eq!(store.get(1338).unwrap().as_ref(), b"new");
    }

    #[test]
    fn descriptor_cache_is_bounded() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout).unwrap();
        let capacity = store.read_handle_family_capacity_for_test();
        let capacity_to_fill = capacity.saturating_add(4);

        for object_id in 0..u64::try_from(capacity_to_fill).expect("cache capacity fits u64") {
            store.put(object_id, b"x").unwrap();
            let mut out = [0_u8; 1];
            assert_eq!(store.read_into(object_id, 0, &mut out), Some(1));
        }

        let stats = store.read_handle_stats();
        assert_eq!(stats.cached, capacity);
        assert!(stats.evictions >= 1);
    }

    #[test]
    fn emfile_retry_evicts_cached_descriptors_before_reopening() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout).unwrap();

        for object_id in 0..4 {
            store.put(object_id, b"x").unwrap();
            let mut out = [0_u8; 1];
            assert_eq!(store.read_into(object_id, 0, &mut out), Some(1));
        }
        let cached_before = store.read_handle_stats().cached;
        assert!(cached_before >= 4);

        store.put(99, b"y").unwrap();
        store.invalidate_cached_read_handle(99);
        let mut attempts = 0usize;
        let file = store
            .cached_read_handle_from_cache(99, &store.shared.read_handles, |_this, path| {
                attempts += 1;
                if attempts == 1 {
                    return Err(platform::too_many_open_files_error_for_test());
                }
                platform::open_read_only(path).map(|file| (file, PayloadFileIoMode::Buffered))
            })
            .unwrap();
        drop(file);

        assert_eq!(attempts, 2);
        assert!(store.read_handle_stats().cached < cached_before + 1);
    }

    #[test]
    fn descriptor_pressure_retry_skips_reopen_when_cache_is_empty() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout).unwrap();

        store.put(99, b"y").unwrap();
        store.invalidate_cached_read_handle(99);
        let mut attempts = 0usize;
        let error = store
            .cached_read_handle_from_cache(99, &store.shared.read_handles, |_this, _path| {
                attempts += 1;
                Err(platform::too_many_open_files_error_for_test())
            })
            .unwrap_err();

        assert!(platform::is_too_many_open_files_error(&error));
        assert_eq!(attempts, 1);
    }

    #[test]
    fn descriptor_pressure_retry_returns_second_open_error() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store = FilePayloadStore::open(layout).unwrap();

        for object_id in 0..4 {
            store.put(object_id, b"x").unwrap();
            let mut out = [0_u8; 1];
            assert_eq!(store.read_into(object_id, 0, &mut out), Some(1));
        }

        store.put(99, b"y").unwrap();
        store.invalidate_cached_read_handle(99);
        let mut attempts = 0usize;
        let error = store
            .cached_read_handle_from_cache(99, &store.shared.read_handles, |_this, _path| {
                attempts += 1;
                if attempts == 1 {
                    return Err(platform::too_many_open_files_error_for_test());
                }
                Err(io::Error::from(io::ErrorKind::NotFound))
            })
            .unwrap_err();

        assert_eq!(attempts, 2);
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn sfs753_failed_intent_write_removes_uncommitted_staged_payloads() {
        for (sync_mode, fail_intent_barrier) in [
            (LocalPayloadSyncMode::Durable, false),
            (LocalPayloadSyncMode::Durable, true),
            (LocalPayloadSyncMode::Fast, false),
        ] {
            for batch in [false, true] {
                let temp = studiofs_test_support::workspace_target_tempdir("test-");
                let layout = LocalPayloadLayout::from_cache_root(temp.path());
                let store =
                    FilePayloadStore::open_with_sync_mode(layout.clone(), sync_mode).unwrap();
                store.put(1, b"kept").unwrap();
                let intent_dir = layout.tmp_dir.join(LOCAL_PAYLOAD_BATCH_INTENT_DIR);
                if fail_intent_barrier {
                    store.fail_next_directory_sync_for_test(&intent_dir);
                } else {
                    std::fs::remove_dir(&intent_dir).unwrap();
                    std::fs::write(&intent_dir, b"blocked directory").unwrap();
                }
                let entries = [
                    PayloadBatchEntry {
                        object_id: 80,
                        data: b"new",
                    },
                    PayloadBatchEntry {
                        object_id: 81,
                        data: b"new",
                    },
                ];
                assert!(
                    if batch {
                        store.put_batch(&entries).map(PayloadBatchCommit::complete)
                    } else {
                        store.put(80, b"new")
                    }
                    .is_err()
                );
                for entry in &entries {
                    assert!(!layout.payload_object_path(entry.object_id).exists());
                }
                let mut dirs = vec![layout.tmp_dir.clone()];
                dirs.extend(entries.iter().map(|entry| {
                    layout
                        .payload_object_path(entry.object_id)
                        .parent()
                        .unwrap()
                        .to_path_buf()
                }));
                for dir in dirs {
                    if !dir.exists() {
                        continue;
                    }
                    assert!(
                        std::fs::read_dir(dir).unwrap().all(|entry| {
                            !entry
                                .unwrap()
                                .file_name()
                                .to_string_lossy()
                                .ends_with(".tmp")
                        }),
                        "failed intent write leaked staged payload bytes"
                    );
                }
                if fail_intent_barrier {
                    assert!(
                        std::fs::read_dir(&intent_dir).unwrap().next().is_none(),
                        "failed intent barrier left an unowned marker before payload rename"
                    );
                }
                assert_eq!(store.get(1).unwrap().as_ref(), b"kept");
            }
        }
    }

    #[test]
    fn sfs753_failed_payload_removal_retains_intent_and_reports_error() {
        for sync_mode in [LocalPayloadSyncMode::Durable, LocalPayloadSyncMode::Fast] {
            let temp = studiofs_test_support::workspace_target_tempdir("test-");
            let layout = LocalPayloadLayout::from_cache_root(temp.path());
            let store = FilePayloadStore::open_with_sync_mode(layout.clone(), sync_mode).unwrap();
            let commit = store
                .put_batch(&[
                    PayloadBatchEntry {
                        object_id: 90,
                        data: b"blocked",
                    },
                    PayloadBatchEntry {
                        object_id: 91,
                        data: b"removed",
                    },
                ])
                .unwrap();
            let intent_path = commit.intent_path.clone();
            let blocked_path = layout.payload_object_path(90);
            std::fs::remove_file(&blocked_path).unwrap();
            std::fs::create_dir(&blocked_path).unwrap();
            let before = store.sync_barrier_snapshot().per_put_dir_sync_calls;
            assert!(store.rollback_batch(&[90, 91], commit).is_err());
            assert!(
                intent_path.exists(),
                "failed rollback discarded recovery evidence"
            );
            assert!(blocked_path.is_dir());
            assert!(!layout.payload_object_path(91).exists());
            let shard_count = [90, 91]
                .into_iter()
                .map(|id| {
                    layout
                        .payload_object_path(id)
                        .parent()
                        .unwrap()
                        .to_path_buf()
                })
                .collect::<HashSet<_>>()
                .len() as u64;
            assert_eq!(
                store.sync_barrier_snapshot().per_put_dir_sync_calls - before,
                if sync_mode == LocalPayloadSyncMode::Durable {
                    shard_count
                } else {
                    0
                },
                "one failed unlink must not suppress successful deletion barriers"
            );
        }
    }

    #[test]
    fn durable_mode_keeps_per_put_sync_barriers() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store =
            FilePayloadStore::open_with_sync_mode(layout, LocalPayloadSyncMode::Durable).unwrap();
        store.put(7001, b"payload").unwrap();

        let stats = store.sync_barrier_snapshot();
        assert_eq!(
            stats.per_put_file_sync_calls, 2,
            "durable mode must sync both payload and intent temp bytes before rename"
        );
        assert_eq!(
            stats.per_put_dir_sync_calls, 3,
            "durable puts need intent + tmp + payload directory barriers"
        );
        assert_eq!(stats.pending_grouped_file_syncs, 0);
        assert_eq!(stats.pending_grouped_dir_syncs, 0);
        store.put(7002, b"second payload").unwrap();
        assert_eq!(store.sync_barrier_snapshot().per_put_dir_sync_calls, 6);
    }

    #[test]
    fn fast_mode_tracks_nested_shard_directories_across_batches() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let object_ids = [107, 632, 8001];
        assert_eq!(
            LocalPayloadLayout::payload_shard(object_ids[0]),
            LocalPayloadLayout::payload_shard(object_ids[1])
        );
        let mut expected_dirs = HashSet::new();
        for object_id in object_ids {
            let path = layout.payload_object_path(object_id);
            let dir = path.parent().unwrap();
            assert_eq!(
                dir.strip_prefix(&layout.payload_objects_dir)
                    .unwrap()
                    .components()
                    .count(),
                2
            );
            expected_dirs.insert(dir.to_path_buf());
        }
        let store =
            FilePayloadStore::open_with_sync_mode(layout, LocalPayloadSyncMode::Fast).unwrap();
        for object_id in object_ids {
            store.put(object_id, b"payload").unwrap();
        }
        assert_eq!(store.sync_barrier_snapshot().pending_grouped_dir_syncs, 2);
        assert_eq!(
            *store.shared.pending_grouped_sync.directories.lock(),
            expected_dirs,
        );
        let entries = object_ids.map(|object_id| PayloadBatchEntry {
            object_id,
            data: b"payload",
        });
        store.put_batch(&entries).unwrap().complete();
        assert_eq!(
            *store.shared.pending_grouped_sync.directories.lock(),
            expected_dirs,
        );
        store.sync_data().unwrap();
        assert!(
            store
                .shared
                .pending_grouped_sync
                .directories
                .lock()
                .is_empty()
        );
    }

    #[test]
    fn fast_mode_skips_put_barriers_on_grouped_sync_data() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store =
            FilePayloadStore::open_with_sync_mode(layout, LocalPayloadSyncMode::Fast).unwrap();
        store.put(8001, b"one").unwrap();
        store.put(8002, b"two").unwrap();

        let before_sync = store.sync_barrier_snapshot();
        assert_eq!(before_sync.per_put_file_sync_calls, 0);
        assert_eq!(before_sync.per_put_dir_sync_calls, 0);
        assert!(
            before_sync.pending_grouped_file_syncs >= 2,
            "fast mode should queue payload files for grouped sync_data barriers"
        );
        assert!(
            before_sync.pending_grouped_dir_syncs >= 1,
            "fast mode should queue directories for grouped sync_data barriers"
        );
        let object_capacity_before_sync = store
            .shared
            .pending_grouped_sync
            .object_ids
            .lock()
            .capacity();
        let dir_capacity_before_sync = store
            .shared
            .pending_grouped_sync
            .directories
            .lock()
            .capacity();

        store.sync_data().unwrap();
        let after_sync = store.sync_barrier_snapshot();
        assert_eq!(after_sync.pending_grouped_file_syncs, 0);
        assert_eq!(after_sync.pending_grouped_dir_syncs, 0);
        assert_eq!(after_sync.grouped_file_sync_calls, 0);
        assert_eq!(after_sync.grouped_dir_sync_calls, 0);
        assert!(
            store
                .shared
                .pending_grouped_sync
                .object_ids
                .lock()
                .capacity()
                >= object_capacity_before_sync
        );
        assert!(
            store
                .shared
                .pending_grouped_sync
                .directories
                .lock()
                .capacity()
                >= dir_capacity_before_sync
        );
    }

    #[test]
    fn fast_mode_requeues_only_unsynced_grouped_file_targets_after_grouped_sync_failure() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store =
            FilePayloadStore::open_with_sync_mode(layout, LocalPayloadSyncMode::Fast).unwrap();
        store.put(8101, b"one").unwrap();
        store.put(8102, b"two").unwrap();

        let (pending_object_ids, pending_dirs) = store.take_grouped_sync_targets();
        assert_eq!(store.sync_barrier_snapshot().pending_grouped_file_syncs, 0);
        assert_eq!(store.sync_barrier_snapshot().pending_grouped_dir_syncs, 0);

        let mut succeeded_once = false;
        let error = store
            .sync_pending_grouped_targets(
                pending_object_ids.clone(),
                pending_dirs.clone(),
                |_object_id| {
                    if !succeeded_once {
                        succeeded_once = true;
                        return Ok(());
                    }
                    Err(FilePayloadStoreError::Io(io::Error::other(
                        "simulated grouped sync failure",
                    )))
                },
                |_dir| Ok(()),
            )
            .unwrap_err();
        assert!(matches!(error, FilePayloadStoreError::Io(_)));

        let after_failure = store.sync_barrier_snapshot();
        assert_eq!(
            after_failure.pending_grouped_file_syncs,
            pending_object_ids.len().saturating_sub(1)
        );
        assert_eq!(after_failure.pending_grouped_dir_syncs, pending_dirs.len());
    }

    #[test]
    fn fast_mode_requeues_only_unsynced_grouped_dirs_after_grouped_dir_sync_failure() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store =
            FilePayloadStore::open_with_sync_mode(layout, LocalPayloadSyncMode::Fast).unwrap();
        store.put(8151, b"one").unwrap();
        store.put(8152, b"two").unwrap();

        let (pending_object_ids, pending_dirs) = store.take_grouped_sync_targets();
        assert!(pending_dirs.len() >= 2);

        let mut synced_dirs = 0usize;
        let error = store
            .sync_pending_grouped_targets(
                pending_object_ids.clone(),
                pending_dirs.clone(),
                |_object_id| Ok(()),
                |_dir| {
                    if synced_dirs == 0 {
                        synced_dirs += 1;
                        return Ok(());
                    }
                    Err(FilePayloadStoreError::Io(io::Error::other(
                        "simulated grouped dir sync failure",
                    )))
                },
            )
            .unwrap_err();
        assert!(matches!(error, FilePayloadStoreError::Io(_)));

        let after_failure = store.sync_barrier_snapshot();
        assert_eq!(after_failure.pending_grouped_file_syncs, 0);
        assert_eq!(
            after_failure.pending_grouped_dir_syncs,
            pending_dirs.len().saturating_sub(1)
        );
        assert!(
            store
                .shared
                .pending_grouped_sync
                .directories
                .lock()
                .iter()
                .all(|dir| {
                    dir.strip_prefix(&store.layout.payload_objects_dir)
                        .is_ok_and(|relative| relative.components().count() == 2)
                })
        );
    }

    #[test]
    fn fast_mode_put_batch_skips_barriers_on_grouped_sync_data() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store =
            FilePayloadStore::open_with_sync_mode(layout, LocalPayloadSyncMode::Fast).unwrap();
        let entries = [
            PayloadBatchEntry {
                object_id: 8201,
                data: b"one",
            },
            PayloadBatchEntry {
                object_id: 8202,
                data: b"two",
            },
        ];

        store.put_batch(&entries).unwrap().complete();

        let before_sync = store.sync_barrier_snapshot();
        assert_eq!(before_sync.per_put_file_sync_calls, 0);
        assert_eq!(before_sync.per_put_dir_sync_calls, 0);
        assert!(
            before_sync.pending_grouped_file_syncs >= entries.len(),
            "fast mode batched put should queue every payload for grouped sync_data barriers"
        );
        assert!(
            before_sync.pending_grouped_dir_syncs >= 1,
            "fast mode batched put should queue directories for grouped sync_data barriers"
        );
        assert_eq!(store.get(8201).unwrap().as_ref(), b"one");
        assert_eq!(store.get(8202).unwrap().as_ref(), b"two");

        store.sync_data().unwrap();

        let after_sync = store.sync_barrier_snapshot();
        assert_eq!(after_sync.pending_grouped_file_syncs, 0);
        assert_eq!(after_sync.pending_grouped_dir_syncs, 0);
        assert_eq!(after_sync.grouped_file_sync_calls, 0);
        assert_eq!(after_sync.grouped_dir_sync_calls, 0);
    }

    #[test]
    fn fast_mode_put_batch_stages_payload_files_concurrently() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store =
            FilePayloadStore::open_with_sync_mode(layout, LocalPayloadSyncMode::Fast).unwrap();
        store.set_test_staging_delay_ms(50);
        let entries = [
            PayloadBatchEntry {
                object_id: 8301,
                data: b"one",
            },
            PayloadBatchEntry {
                object_id: 8302,
                data: b"two",
            },
            PayloadBatchEntry {
                object_id: 8303,
                data: b"three",
            },
            PayloadBatchEntry {
                object_id: 8304,
                data: b"four",
            },
        ];

        store.put_batch(&entries).unwrap().complete();

        let writes = store.write_mode_snapshot();
        assert!(
            writes.max_staging_writes > 1,
            "batched payload staging should allow multiple temp-file writes in flight"
        );
        assert_eq!(store.get(8301).unwrap().as_ref(), b"one");
        assert_eq!(store.get(8304).unwrap().as_ref(), b"four");
    }

    #[test]
    fn fast_mode_put_batch_uses_bounded_staging_workers_for_large_batches() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store =
            FilePayloadStore::open_with_sync_mode(layout, LocalPayloadSyncMode::Fast).unwrap();
        let payloads = [
            b"payload-0".as_slice(),
            b"payload-1".as_slice(),
            b"payload-2".as_slice(),
            b"payload-3".as_slice(),
            b"payload-4".as_slice(),
            b"payload-5".as_slice(),
            b"payload-6".as_slice(),
            b"payload-7".as_slice(),
        ];
        let entries: Vec<_> = payloads
            .iter()
            .enumerate()
            .map(|(idx, data)| PayloadBatchEntry {
                object_id: 8350 + idx as u64,
                data,
            })
            .collect();

        store.put_batch(&entries).unwrap().complete();

        let writes = store.write_mode_snapshot();
        assert!(
            writes.staging_worker_starts <= FAST_BATCH_STAGING_MAX_CONCURRENCY as u64,
            "large batches should reuse a bounded worker set instead of spawning one thread per payload"
        );
        assert_eq!(store.get(8350).unwrap().as_ref(), b"payload-0");
        assert_eq!(store.get(8357).unwrap().as_ref(), b"payload-7");
    }

    #[test]
    fn fast_mode_put_batch_recovers_interruption_before_intent() {
        use crate::runtime::{
            CacheIndex, LocalPayloadStartupReconcileMode, reconcile_startup_state,
        };
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        let store =
            FilePayloadStore::open_with_sync_mode(layout.clone(), LocalPayloadSyncMode::Fast)
                .unwrap();
        let prepared = PreparedBatchPayload {
            entry: PayloadBatchEntry {
                object_id: 8401,
                data: b"payload",
            },
            payload_path: layout.payload_object_path(8401),
            payload_dir: layout
                .payload_object_path(8401)
                .parent()
                .unwrap()
                .to_path_buf(),
        };
        std::fs::create_dir_all(&prepared.payload_dir).unwrap();

        let mut staged = store
            .stage_one_batch_payload(&prepared, false, true)
            .unwrap();

        // Simulate process exit before the batch intent or a rename is written.
        let path = std::mem::take(&mut staged.temp_path);
        drop(staged);
        drop(store);
        assert!(path.exists());
        let index = CacheIndex::open(&layout.redb_index_path).unwrap();
        let report = reconcile_startup_state(
            &layout,
            &index,
            LocalPayloadStartupReconcileMode::Lightweight,
        )
        .unwrap();
        assert!(!path.exists());
        assert_eq!(report.temp_files_removed, 1);
        assert!(!prepared.payload_path.exists());
    }
}

#[derive(Debug)]
struct PreparedBatchPayload<'a> {
    entry: PayloadBatchEntry<'a>,
    payload_path: PathBuf,
    payload_dir: PathBuf,
}

#[derive(Debug)]
struct StagedBatchPayload<'a> {
    entry: PayloadBatchEntry<'a>,
    payload_path: PathBuf,
    payload_dir: PathBuf,
    temp_path: PathBuf,
    read_handle: Option<Arc<CachedReadHandle>>,
}

// Until rename, ownership follows the staged entry through worker-local and joined
// vectors. Early returns (including a sibling worker failure) drop every owner.
impl Drop for StagedBatchPayload<'_> {
    fn drop(&mut self) {
        if !self.temp_path.as_os_str().is_empty() {
            drop(self.read_handle.take());
            let _ = std::fs::remove_file(&self.temp_path);
        }
    }
}

#[derive(Debug)]
struct StagedPayloadFile {
    path: PathBuf,
    file: File,
    io_mode: PayloadFileIoMode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PayloadFileIoMode {
    Buffered,
    Unbuffered,
}

fn staged_read_handle(
    file: File,
    io_mode: PayloadFileIoMode,
    retain: bool,
) -> Option<Arc<CachedReadHandle>> {
    #[cfg(windows)]
    {
        retain.then(|| Arc::new(CachedReadHandle::new(file, io_mode)))
    }
    #[cfg(not(windows))]
    {
        let _ = (file, io_mode, retain);
        None
    }
}
