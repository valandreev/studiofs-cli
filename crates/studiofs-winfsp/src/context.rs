#![cfg(windows)]
//! FileSystemContext implementation — bridges WinFSP calls to StudioVfs.

mod buffers;
#[path = "directory_cache.rs"]
mod directory_cache;
mod handle_drain;
mod invalidation;
mod plans;
mod projected;
use projected::{
    FILE_OVERWRITE_DISPOSITION, FILE_OVERWRITE_IF_DISPOSITION, FILE_SUPERSEDE_DISPOSITION,
};

use std::ffi::c_void;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use buffers::SendConstBuffer;
use directory_cache::{
    CachedDirInfo, DirectorySnapshot, DirectorySnapshotCache, DirectorySnapshotCacheKey,
    DirectorySnapshotChild, prepare_directory_entry,
};
use futures::FutureExt;
use handle_drain::{CallbackBarrierState, WinfspHandleDrainFacade};
pub(crate) use invalidation::PreparedWinfspNotifications;
#[cfg(test)]
use invalidation::{
    FILE_ACTION_MODIFIED, FILE_ACTION_REMOVED, FILE_NOTIFY_CHANGE_ATTRIBUTES,
    FILE_NOTIFY_CHANGE_DIR_NAME, FILE_NOTIFY_CHANGE_FILE_NAME, FILE_NOTIFY_CHANGE_LAST_WRITE,
    FILE_NOTIFY_CHANGE_SIZE, build_notify_info, ino_to_windows_path, notify_filter_for_kind,
};
pub use invalidation::{WinfspDeliverySnapshot, WinfspInvalidationQueue, WinfspKernelInvalidator};
use parking_lot::{Condvar, Mutex};
use plans::{CreateCallbackPlan, RenameCallbackPlan};
use studiofs_meta::types::{SetattrArgs, TimeSpec};
use studiofs_meta::{FileType, Ino, InodeAttr, MetaError, ROOT_INO};
use studiofs_vfs::vfs::OsCacheParticipation;
use studiofs_vfs::{
    BridgeVfsErrorKind, LocalSyncPolicy, NamespacePathStyle, OpenFlags, ReadAheadOwner, StudioVfs,
    VfsError, classify_vfs_error, is_hidden_platform_root_metadata_name, normalize_attr_times,
};
use tokio::runtime::Handle;
use tracing::{debug, error, info, trace, warn};
use windows::Win32::Foundation::{
    NTSTATUS, STATUS_BUFFER_TOO_SMALL, STATUS_DISK_FULL, STATUS_END_OF_FILE, STATUS_FILE_TOO_LARGE,
    STATUS_IO_DEVICE_ERROR, STATUS_IO_REPARSE_DATA_INVALID, STATUS_MEDIA_WRITE_PROTECTED,
    STATUS_NOT_SUPPORTED,
};
use windows::Win32::Security::{
    Authorization::ConvertStringSecurityDescriptorToSecurityDescriptorW,
    GetSecurityDescriptorLength, PSECURITY_DESCRIPTOR,
};
use windows::Win32::Storage::FileSystem::MAXIMUM_REPARSE_DATA_BUFFER_SIZE;
use winfsp::U16CStr;
use winfsp::filesystem::*;
use winfsp::filesystem::{AsyncFileSystemContext, DirBuffer};
use winfsp_sys::{
    FILE_ACCESS_RIGHTS, FILE_FLAGS_AND_ATTRIBUTES, FspFileSystemGetOperationContext,
    FspFsctlTransactCreateKind,
};

use crate::cache_policy::WinfspMetadataCachePolicy;
use crate::{ensure_winfsp_runtime_loaded, ensure_winfsp_runtime_loaded_or_panic};

// Windows reparse point constants
const IO_REPARSE_TAG_SYMLINK: u32 = 0xA000_000C;
const WINFSP_INDEX_NUMBER_RECORD_MASK: u64 = 0x0000_FFFF_FFFF_FFFF;
const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x0010;
const FILE_ATTRIBUTE_ARCHIVE: u32 = 0x0020;
const FILE_ATTRIBUTE_NORMAL: u32 = 0x0080;
const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
const FILE_DIRECTORY_FILE_OPTION: u32 = 0x0000_0001;
#[cfg(test)]
const DELETE_ACCESS: FILE_ACCESS_RIGHTS = 0x0001_0000;
const FILE_READ_DATA_ACCESS: FILE_ACCESS_RIGHTS = 0x0001;
const FILE_WRITE_DATA_ACCESS: FILE_ACCESS_RIGHTS = 0x0002;
const FILE_APPEND_DATA_ACCESS: FILE_ACCESS_RIGHTS = 0x0004;
#[cfg(test)]
const FILE_GENERIC_READ_ACCESS: FILE_ACCESS_RIGHTS = 0x0012_0089;
#[cfg(test)]
const FILE_GENERIC_WRITE_ACCESS: FILE_ACCESS_RIGHTS = 0x0012_0116;
#[cfg(test)]
const FILE_READ_ATTRIBUTES_ACCESS: FILE_ACCESS_RIGHTS = 0x0080;
#[cfg(test)]
const FILE_WRITE_ATTRIBUTES_ACCESS: FILE_ACCESS_RIGHTS = 0x0100;
#[cfg(test)]
const READ_CONTROL_ACCESS: FILE_ACCESS_RIGHTS = 0x0002_0000;
#[cfg(test)]
const SYNCHRONIZE_ACCESS: FILE_ACCESS_RIGHTS = 0x0010_0000;
const DEFAULT_DIR_MODE: u16 = 0o755;
const DEFAULT_FILE_MODE: u16 = 0o644;
const PATH_STACK_BUFFER_BYTES: usize = 1024;
const DEFAULT_VOLUME_LABEL: &str = "StudioFS";

fn load_volume_label(vfs: &StudioVfs) -> String {
    vfs.volume_name().unwrap_or_else(|error| {
        warn!(
            error_kind = ?classify_vfs_error(&error),
            "failed to load volume label; using the default label"
        );
        DEFAULT_VOLUME_LABEL.to_owned()
    })
}

// ─── NTSTATUS constants ──────────────────────────────────────────────────────

const STATUS_OBJECT_NAME_NOT_FOUND: NTSTATUS = NTSTATUS(0xC000_0034_u32 as i32);
const STATUS_OBJECT_NAME_COLLISION: NTSTATUS = NTSTATUS(0xC000_0035_u32 as i32);
const STATUS_OBJECT_NAME_INVALID: NTSTATUS = NTSTATUS(0xC000_0033_u32 as i32);
const STATUS_DIRECTORY_NOT_EMPTY: NTSTATUS = NTSTATUS(0xC000_0101_u32 as i32);
const STATUS_NOT_A_DIRECTORY: NTSTATUS = NTSTATUS(0xC000_0103_u32 as i32);
const STATUS_FILE_IS_A_DIRECTORY: NTSTATUS = NTSTATUS(0xC000_00BA_u32 as i32);
const STATUS_UNRECOGNIZED_VOLUME: NTSTATUS = NTSTATUS(0xC000_014F_u32 as i32);
const STATUS_DATA_ERROR: NTSTATUS = NTSTATUS(0xC000_003E_u32 as i32);
const STATUS_DISK_CORRUPT_ERROR: NTSTATUS = NTSTATUS(0xC000_0032_u32 as i32);
const STATUS_BAD_NETWORK_PATH: NTSTATUS = NTSTATUS(0xC000_00BE_u32 as i32);
const STATUS_IO_TIMEOUT: NTSTATUS = NTSTATUS(0xC000_00B5_u32 as i32);
const STATUS_INSUFFICIENT_RESOURCES: NTSTATUS = NTSTATUS(0xC000_009A_u32 as i32);
const STATUS_UNSUCCESSFUL: NTSTATUS = NTSTATUS(0xC000_0001_u32 as i32);
const STATUS_INVALID_PARAMETER: NTSTATUS = NTSTATUS(0xC000_000D_u32 as i32);
const STATUS_CANCELLED: NTSTATUS = NTSTATUS(0xC000_0120_u32 as i32);
const STATUS_ACCESS_DENIED: NTSTATUS = NTSTATUS(0xC000_0022_u32 as i32);
const STATUS_NOT_A_REPARSE_POINT: NTSTATUS = NTSTATUS(0xC000_0275_u32 as i32);
const STATUS_EA_TOO_LARGE: NTSTATUS = NTSTATUS(0xC000_0050_u32 as i32);
pub(crate) const MAX_WINDOWS_COMPONENT_UTF16_UNITS: usize = 255;

/// Tracker state bit that rejects new admissions; low bits count in-flight work.
const ASYNC_CALLBACK_CLOSED: usize = 1 << (usize::BITS - 1);

/// Tracks async WinFSP operations that retain an Arc<StudioVfs> after the
/// native callback has returned STATUS_PENDING.
///
/// Entry and exit are lock-free. The mutex/condvar pair is touched only after
/// `close`, so shutdown waits for exactly the callbacks admitted before it.
pub(crate) struct WinfspAsyncCallbackTracker {
    state: AtomicUsize,
    quiescent_lock: Mutex<()>,
    quiescent: Condvar,
}

impl WinfspAsyncCallbackTracker {
    fn new() -> Self {
        Self {
            state: AtomicUsize::new(0),
            quiescent_lock: Mutex::new(()),
            quiescent: Condvar::new(),
        }
    }

    /// Async callbacks must call this before touching their IRP buffer. Mount
    /// shutdown stops the dispatcher, which unmaps those buffers, once the
    /// count reaches zero after `close`; a future queued later is rejected here
    /// and only completes its IRP from winfsp's own response copy.
    fn try_enter(self: &Arc<Self>) -> winfsp::Result<AsyncCallbackGuard> {
        let mut state = self.state.load(Ordering::Acquire);
        loop {
            if state & ASYNC_CALLBACK_CLOSED != 0 {
                return Err(winfsp::FspError::from(STATUS_CANCELLED));
            }
            match self.state.compare_exchange_weak(
                state,
                state + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(AsyncCallbackGuard {
                        tracker: Arc::clone(self),
                    });
                }
                Err(actual) => state = actual,
            }
        }
    }

    /// Counts work even after `close`: WinFSP has already returned
    /// STATUS_PENDING for futures queued via `spawn_task`, so they must run to
    /// complete the request (their own `try_enter` then reports
    /// STATUS_CANCELLED) and the shutdown drain must wait for them.
    fn enter_task(self: &Arc<Self>) -> AsyncCallbackGuard {
        self.state.fetch_add(1, Ordering::AcqRel);
        AsyncCallbackGuard {
            tracker: Arc::clone(self),
        }
    }

    fn leave(&self) {
        let previous = self.state.fetch_sub(1, Ordering::AcqRel);
        debug_assert!((previous & !ASYNC_CALLBACK_CLOSED) > 0);
        if previous == (ASYNC_CALLBACK_CLOSED | 1) {
            // Taking the lock orders this notify after a waiter's count check.
            let _lock = self.quiescent_lock.lock();
            self.quiescent.notify_all();
        }
    }

    pub(crate) fn close(&self) {
        self.state.fetch_or(ASYNC_CALLBACK_CLOSED, Ordering::AcqRel);
        let _lock = self.quiescent_lock.lock();
        self.quiescent.notify_all();
    }

    /// Waits for admitted work to finish. Exits notify only after `close`.
    pub(crate) fn wait_for_quiescence(&self, timeout: std::time::Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut lock = self.quiescent_lock.lock();
        while self.in_flight() != 0 {
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            if self.quiescent.wait_for(&mut lock, remaining).timed_out() {
                return self.in_flight() == 0;
            }
        }
        true
    }

    fn in_flight(&self) -> usize {
        self.state.load(Ordering::Acquire) & !ASYNC_CALLBACK_CLOSED
    }
}

struct AsyncCallbackGuard {
    tracker: Arc<WinfspAsyncCallbackTracker>,
}

impl Drop for AsyncCallbackGuard {
    fn drop(&mut self) {
        self.tracker.leave();
    }
}

// ─── File Handle ─────────────────────────────────────────────────────────────

/// Per-open-file context.
pub struct StudioFileHandle {
    ino: Ino,
    is_dir: bool,
    /// VFS file handle (0 for directories).
    fh: u64,
    /// Open flags derived from WinFSP `CreateOptions`.
    open_flags: OpenFlags,
    /// Buffered handles defer the strict local barrier to explicit flush/close.
    write_local_sync_policy: LocalSyncPolicy,
    /// WinFSP `Create.Opened.DisableCache` returned for this handle.
    disable_os_cache: bool,
    /// Number of WinFSP read callbacks served by this handle.
    read_callbacks: AtomicU64,
    /// Bytes served through WinFSP read callbacks for this handle.
    read_callback_bytes: AtomicU64,
    /// WinFSP directory buffer for efficient directory enumeration.
    dir_buffer: Arc<DirBuffer>,
    /// Captured text for synthetic runtime stats reads.
    runtime_stats_snapshot: Option<Vec<u8>>,
}

impl StudioFileHandle {
    #[cfg(test)]
    fn new(ino: Ino, is_dir: bool, fh: u64, open_flags: OpenFlags) -> Self {
        Self::new_with_local_sync_policy(
            ino,
            is_dir,
            fh,
            open_flags,
            LocalSyncPolicy::Opportunistic,
        )
    }

    fn new_with_local_sync_policy(
        ino: Ino,
        is_dir: bool,
        fh: u64,
        open_flags: OpenFlags,
        write_local_sync_policy: LocalSyncPolicy,
    ) -> Self {
        ensure_winfsp_runtime_loaded_or_panic();
        Self {
            ino,
            is_dir,
            fh,
            open_flags,
            write_local_sync_policy,
            disable_os_cache: false,
            read_callbacks: AtomicU64::new(0),
            read_callback_bytes: AtomicU64::new(0),
            dir_buffer: Arc::new(DirBuffer::new()),
            runtime_stats_snapshot: None,
        }
    }

    fn with_runtime_stats_snapshot(mut self, snapshot: Vec<u8>) -> Self {
        self.runtime_stats_snapshot = Some(snapshot);
        self
    }

    fn set_disable_os_cache(&mut self, disable_os_cache: bool) {
        self.disable_os_cache = disable_os_cache;
    }

    fn record_read_callback(&self, bytes: u32) {
        self.read_callbacks.fetch_add(1, Ordering::Relaxed);
        self.read_callback_bytes
            .fetch_add(u64::from(bytes), Ordering::Relaxed);
    }

    fn read_callback_snapshot(&self) -> (u64, u64) {
        (
            self.read_callbacks.load(Ordering::Relaxed),
            self.read_callback_bytes.load(Ordering::Relaxed),
        )
    }
}

struct PendingStudioFileHandle<'a> {
    context: &'a StudioFsContext,
    handle: Option<StudioFileHandle>,
}

impl<'a> PendingStudioFileHandle<'a> {
    fn new(context: &'a StudioFsContext, handle: StudioFileHandle) -> Self {
        Self {
            context,
            handle: Some(handle),
        }
    }

    fn handle(&self) -> &StudioFileHandle {
        self.handle
            .as_ref()
            .expect("pending WinFSP handle already returned")
    }

    fn handle_mut(&mut self) -> &mut StudioFileHandle {
        self.handle
            .as_mut()
            .expect("pending WinFSP handle already returned")
    }

    fn into_inner(mut self) -> StudioFileHandle {
        self.handle
            .take()
            .expect("pending WinFSP handle already returned")
    }
}

impl Drop for PendingStudioFileHandle<'_> {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.as_ref() {
            self.context.release_unreturned_handle(handle);
        }
    }
}

trait SpawnWaitFallback: Sized {
    fn task_panic_fallback() -> Self;
    /// Reports a result nobody waited for; only bounded waits abandon tasks.
    fn report_abandoned(self) {}
}

impl<T> SpawnWaitFallback for studiofs_vfs::VfsResult<T> {
    fn task_panic_fallback() -> Self {
        Err(studiofs_vfs::VfsError::Other(
            "WinFSP callback task panicked".to_string(),
        ))
    }

    fn report_abandoned(self) {
        match self {
            Ok(_) => debug!("abandoned WinFSP callback task completed in the background"),
            Err(error) => warn!(
                error = %error,
                "abandoned WinFSP callback task completed with an error"
            ),
        }
    }
}

impl<T> SpawnWaitFallback for winfsp::Result<T> {
    fn task_panic_fallback() -> Self {
        Err(winfsp::FspError::from(STATUS_UNSUCCESSFUL))
    }
}

fn panic_payload_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<&'static str>() {
        (*message).to_string()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

/// Map WinFSP granted access to StudioFS open flags.
///
/// StudioFS removed the Windows direct-I/O product surface,
/// so `FILE_NO_INTERMEDIATE_BUFFERING` and `FILE_WRITE_THROUGH` no longer
/// select an alternate read/write data plane. What still matters here is the
/// actual access mask: treating every Windows handle as RDWR confuses VFS
/// access tracking, sticky-error reporting, and last-handle release policy.
fn open_flags_from_access(granted_access: FILE_ACCESS_RIGHTS, _create_options: u32) -> OpenFlags {
    let wants_read = (granted_access & FILE_READ_DATA_ACCESS) != 0;
    let wants_write = (granted_access & (FILE_WRITE_DATA_ACCESS | FILE_APPEND_DATA_ACCESS)) != 0;
    match (wants_read, wants_write) {
        (true, true) => OpenFlags::RDWR,
        (true, false) => OpenFlags::RDONLY,
        (false, true) => OpenFlags::WRONLY,
        (false, false) => OpenFlags::RDONLY,
    }
}

const FILE_DELETE_ON_CLOSE_OPTION: u32 = 0x0000_1000;
const FILE_WRITE_THROUGH_CREATE_OPTION: u32 = 0x0000_0002;
const FILE_NO_INTERMEDIATE_BUFFERING_CREATE_OPTION: u32 = 0x0000_0008;
const FILE_FLAG_NO_BUFFERING_ATTRIBUTE: u32 = 0x2000_0000;
const FILE_FLAG_WRITE_THROUGH_ATTRIBUTE: u32 = 0x8000_0000;
const CREATE_DISPOSITION_SHIFT: u32 = 24;
const FILE_CREATE_DISPOSITION: u32 = 2;
const FILE_OPEN_IF_DISPOSITION: u32 = 3;

fn create_disposition_from_create_options(create_options: u32) -> u32 {
    create_options >> CREATE_DISPOSITION_SHIFT
}

fn should_truncate_existing_file_on_open(create_options: u32, open_flags: OpenFlags) -> bool {
    let disposition = create_disposition_from_create_options(create_options);
    open_flags.allows_write()
        && matches!(
            disposition,
            FILE_OVERWRITE_DISPOSITION | FILE_OVERWRITE_IF_DISPOSITION
        )
}

fn should_open_existing_on_create_collision(create_options: u32) -> bool {
    matches!(
        create_disposition_from_create_options(create_options),
        FILE_SUPERSEDE_DISPOSITION | FILE_OPEN_IF_DISPOSITION | FILE_OVERWRITE_IF_DISPOSITION
    )
}

fn current_winfsp_create_options(callback_create_options: u32) -> u32 {
    // SAFETY: WinFSP exposes the current request only while a callback is
    // running on a dispatcher thread. Outside that context, or in unit tests,
    // this falls back to the callback argument.
    unsafe {
        let operation_context = FspFileSystemGetOperationContext();
        if operation_context.is_null() {
            return callback_create_options;
        }

        let request = (*operation_context).Request;
        if request.is_null() || (*request).Kind != FspFsctlTransactCreateKind as u32 {
            return callback_create_options;
        }

        (*request).Req.Create.CreateOptions
    }
}

fn write_local_sync_policy_from_create_options(create_options: u32) -> LocalSyncPolicy {
    if (create_options
        & (FILE_WRITE_THROUGH_CREATE_OPTION | FILE_NO_INTERMEDIATE_BUFFERING_CREATE_OPTION))
        != 0
    {
        return LocalSyncPolicy::WriteThrough;
    }
    LocalSyncPolicy::Opportunistic
}

fn write_local_sync_policy_from_create_parameters(
    create_options: u32,
    file_attributes: FILE_FLAGS_AND_ATTRIBUTES,
) -> LocalSyncPolicy {
    if (file_attributes & (FILE_FLAG_WRITE_THROUGH_ATTRIBUTE | FILE_FLAG_NO_BUFFERING_ATTRIBUTE))
        != 0
    {
        return LocalSyncPolicy::WriteThrough;
    }
    write_local_sync_policy_from_create_options(create_options)
}

fn should_disable_winfsp_file_cache(
    is_dir: bool,
    open_flags: OpenFlags,
    truncates_on_open: bool,
    create_options: u32,
    file_attributes: FILE_FLAGS_AND_ATTRIBUTES,
) -> bool {
    if is_dir {
        return false;
    }

    let write_through_requested = (create_options & FILE_WRITE_THROUGH_CREATE_OPTION) != 0
        || (file_attributes & FILE_FLAG_WRITE_THROUGH_ATTRIBUTE) != 0;
    let no_buffering_requested = (create_options & FILE_NO_INTERMEDIATE_BUFFERING_CREATE_OPTION)
        != 0
        || (file_attributes & FILE_FLAG_NO_BUFFERING_ATTRIBUTE) != 0;
    let requested_uncached =
        no_buffering_requested || (open_flags.allows_write() && write_through_requested);
    // A read-write handle can still be the writer used by copy tools (for
    // example Total Commander). Keep WinFSP cache writeback out of every
    // write-capable handle so lazy writes cannot arrive after close.
    open_flags.allows_write() || truncates_on_open || requested_uncached
}

fn read_ahead_owner_for_winfsp_handle(granted_access: FILE_ACCESS_RIGHTS) -> ReadAheadOwner {
    // Attribute/DELETE-only opens (stat, rename, unlink) never read data; an
    // eager payload fetch there would silently make the file locally cached.
    if (granted_access & FILE_READ_DATA_ACCESS) == 0 {
        return ReadAheadOwner::Kernel;
    }
    // WinFSP's cache-manager caches the exposed mount, while the VFS still
    // owns the separate local payload cache. Keep VFS prefetch enabled even
    // for cacheable read-only handles so a cold local payload is warmed before
    // the next WinFSP read callback arrives.
    ReadAheadOwner::Vfs
}

fn winfsp_read_cache_diagnostics_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        std::env::var_os("STUDIOFS_WINFSP_READ_CACHE_DIAGNOSTICS").is_some_and(|value| {
            let value = value.to_string_lossy();
            !matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "" | "0" | "false" | "no" | "off"
            )
        })
    })
}

fn winfsp_index_number(attr: &InodeAttr) -> u64 {
    if attr.kind != FileType::RegularFile || attr.committed_content_epoch == 0 {
        return attr.ino;
    }

    // WinFSP exposes `IndexNumber` through NT-style file identity APIs. Masking
    // to the NTFS file-record range avoids leaking sequence-number bits into
    // clients that expect NTFS-compatible values. This preserves the inode plus
    // content-epoch identity signal but accepts the theoretical risk that two
    // active regular files with identical lower 48 inode bits and epoch collide.
    let content_identity = attr.ino
        ^ attr
            .committed_content_epoch
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            .rotate_left(17);

    content_identity & WINFSP_INDEX_NUMBER_RECORD_MASK
}

fn set_current_winfsp_open_disable_cache(disable_cache: bool) {
    // SAFETY: WinFSP exposes the current operation context only while a callback
    // is running on a dispatcher thread. This helper is called only from the
    // Create/Open callbacks after their response buffer has been prepared, and
    // it only toggles the documented Create.Opened.DisableCache response bit.
    unsafe {
        let operation_context = FspFileSystemGetOperationContext();
        if operation_context.is_null() {
            return;
        }

        let response = (*operation_context).Response;
        if response.is_null() {
            return;
        }

        (*response)
            .Rsp
            .Create
            .Opened
            .set_DisableCache(u32::from(disable_cache));
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum CreateCallbackKind {
    Symlink(Vec<u8>),
    Directory,
    RegularFile,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FileSizeCallbackAction {
    KeepLogicalSize,
    SetLogicalSize(u64),
}

fn resolve_create_callback_kind(
    create_options: u32,
    extra_buffer: Option<&[u8]>,
    extra_buffer_is_reparse_point: bool,
) -> CreateCallbackKind {
    if extra_buffer_is_reparse_point
        && let Some(buf) = extra_buffer
        && let Some(target) = decode_symlink_reparse(buf)
    {
        return CreateCallbackKind::Symlink(target);
    }

    if (create_options & FILE_DIRECTORY_FILE_OPTION) != 0 {
        CreateCallbackKind::Directory
    } else {
        CreateCallbackKind::RegularFile
    }
}

fn resolve_file_size_callback_action(
    new_size: u64,
    set_allocation_size: bool,
) -> FileSizeCallbackAction {
    if set_allocation_size && new_size != 0 {
        FileSizeCallbackAction::KeepLogicalSize
    } else {
        FileSizeCallbackAction::SetLogicalSize(new_size)
    }
}

fn build_basic_info_setattr_args(
    file_attributes: u32,
    creation_time: u64,
    last_access_time: u64,
    last_write_time: u64,
) -> SetattrArgs {
    // WinFSP convention: INVALID_FILE_ATTRIBUTES (0xFFFFFFFF) means "don't
    // change". 0 also means "don't change" (per MSDN FILE_BASIC_INFO).
    let win_attrs = if file_attributes != 0 && file_attributes != u32::MAX {
        Some(file_attributes)
    } else {
        None
    };

    SetattrArgs {
        atime: filetime_to_timespec(last_access_time),
        mtime: filetime_to_timespec(last_write_time),
        crtime: filetime_to_timespec(creation_time),
        win_attrs,
        ..SetattrArgs::default()
    }
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

/// Compute Win32 FILE_ATTRIBUTE_* flags from inode attributes.
///
/// If `win_attrs` is stored (non-zero), use it but normalize kind-specific bits
/// (DIRECTORY, REPARSE_POINT) from `attr.kind` so a regular file can never be
/// surfaced to Windows as a directory and vice versa.
fn compute_file_attributes(attr: &InodeAttr) -> u32 {
    let default_attrs = match attr.kind {
        FileType::Directory => FILE_ATTRIBUTE_DIRECTORY,
        FileType::Symlink => FILE_ATTRIBUTE_REPARSE_POINT,
        _ => FILE_ATTRIBUTE_ARCHIVE,
    };
    if attr.win_attrs == 0 {
        return default_attrs;
    }

    let kindless = attr.win_attrs & !(FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT);
    let kind_specific = match attr.kind {
        FileType::Directory => FILE_ATTRIBUTE_DIRECTORY,
        FileType::Symlink => FILE_ATTRIBUTE_REPARSE_POINT,
        _ => 0,
    };
    let attrs = kindless | kind_specific;

    // Clear NORMAL if any other meaningful flags are present.
    let normalized = if attrs & !FILE_ATTRIBUTE_NORMAL != 0 {
        attrs & !FILE_ATTRIBUTE_NORMAL
    } else {
        attrs
    };

    if normalized == 0 {
        default_attrs
    } else {
        normalized
    }
}

fn winfsp_regular_file_allocation_size(size: u64) -> u64 {
    let allocation_unit = u64::from(crate::DEFAULT_ALLOCATION_UNIT_SIZE);
    size.checked_next_multiple_of(allocation_unit)
        .unwrap_or(u64::MAX)
}

/// Convert InodeAttr to WinFSP FileInfo.
fn attr_to_file_info(attr: &InodeAttr) -> FileInfo {
    let times = normalize_attr_times(attr);
    let file_attributes = compute_file_attributes(attr);

    let mut info = FileInfo {
        file_size: attr.size,
        allocation_size: match attr.kind {
            FileType::RegularFile => winfsp_regular_file_allocation_size(attr.size),
            FileType::Directory => 4096u64.max((attr.size + 4095) & !4095),
            FileType::Symlink => (attr.size + 4095) & !4095,
        },
        file_attributes,
        ..Default::default()
    };

    if attr.kind == FileType::Symlink {
        info.reparse_tag = IO_REPARSE_TAG_SYMLINK;
    }

    // Convert timestamps (nanoseconds since epoch → Windows FILETIME)
    // FILETIME is 100ns intervals since 1601-01-01
    // Use effective_crtime() for creation_time: actual birth time, falling back to ctime
    info.creation_time = unix_nanos_to_filetime(times.creation_time_unix_nanos);
    info.last_access_time = unix_nanos_to_filetime(times.atime_unix_nanos);
    info.last_write_time = unix_nanos_to_filetime(times.mtime_unix_nanos);
    info.change_time = unix_nanos_to_filetime(times.ctime_unix_nanos);

    // Remote same-inode content changes need a distinct Windows file identity
    // so WinFSP cache-manager reads cannot reuse stale file-data pages.
    info.index_number = winfsp_index_number(attr);
    // Report actual nlink count (must be ≥1 for files, ≥2 for dirs)
    info.hard_links = if attr.nlink > 0 { attr.nlink } else { 1 };

    info
}

/// Convert Unix timestamp (nanoseconds since epoch) to Windows FILETIME (100ns since 1601-01-01).
fn unix_nanos_to_filetime(unix_nanos: u64) -> u64 {
    const EPOCH_DIFF: u64 = 116_444_736_000_000_000; // Difference between 1601-01-01 and 1970-01-01 in 100ns intervals
    const NANOS_PER_100NS: u64 = 100;

    // Convert nanoseconds to 100ns intervals
    let intervals = unix_nanos / NANOS_PER_100NS;
    intervals.saturating_add(EPOCH_DIFF)
}

/// Resolve a WinFSP path to an inode by walking the directory tree.
///
/// Handles `.` (current dir), `..` (parent dir), and strips trailing
/// dots/spaces from path components (standard Windows path semantics).
fn resolve_path(vfs: &StudioVfs, path: &U16CStr) -> winfsp::Result<InodeAttr> {
    trace!(
        target: "studiofs_winfsp::metadata_baseline::path_resolution",
        "WinFSP path resolution"
    );
    if is_runtime_stats_windows_path(path) {
        return Ok(vfs.runtime_stats_file_attr());
    }
    with_lossy_utf16_path(path, |path| {
        vfs.namespace_resolver(NamespacePathStyle::Windows)
            .resolve_path_for_mount(path)
            .map_err(vfs_to_winfsp_err)
    })
}

/// Decodes the usual short WinFSP path without allocating; long paths fall back
/// to the canonical widestring conversion.
fn with_lossy_utf16_path<T>(path: &U16CStr, f: impl FnOnce(&str) -> T) -> T {
    let mut buffer = [0_u8; PATH_STACK_BUFFER_BYTES];
    let mut length = 0;
    for code_point in std::char::decode_utf16(path.as_slice().iter().copied())
        .map(|result| result.unwrap_or(char::REPLACEMENT_CHARACTER))
    {
        let mut encoded = [0_u8; 4];
        let encoded = code_point.encode_utf8(&mut encoded).as_bytes();
        if encoded.len() > buffer.len().saturating_sub(length) {
            let owned = path.to_string_lossy();
            return f(&owned);
        }
        buffer[length..length + encoded.len()].copy_from_slice(encoded);
        length += encoded.len();
    }

    match std::str::from_utf8(&buffer[..length]) {
        Ok(decoded) => f(decoded),
        Err(_) => {
            let owned = path.to_string_lossy();
            f(&owned)
        }
    }
}

fn is_runtime_stats_windows_path(path: &U16CStr) -> bool {
    let slice = path.as_slice();
    let Some(&first) = slice.first() else {
        return false;
    };
    if first == b'\\' as u16 || first == b'/' as u16 {
        if slice.get(1).copied() != Some(b'.' as u16) {
            return false;
        }
    } else if first != b'.' as u16 {
        return false;
    }

    let s = path.to_string_lossy();
    let trimmed = s.trim_start_matches(['\\', '/']);
    if trimmed.is_empty() || trimmed.contains(['\\', '/']) {
        return false;
    };

    trimmed
        .trim_end_matches([' ', '.'])
        .eq_ignore_ascii_case(".studiofs-runtime-stats")
}

/// Resolve the parent directory inode for a given path.
///
/// Handles `.`, `..`, and trailing-dot/space stripping like `resolve_path`.
fn resolve_parent(vfs: &StudioVfs, path: &U16CStr) -> winfsp::Result<(Ino, Vec<u8>)> {
    with_lossy_utf16_path(path, |path| {
        let parent = vfs
            .namespace_resolver(NamespacePathStyle::Windows)
            .resolve_parent_for_mutation(path)
            .map_err(vfs_to_winfsp_err)?;
        Ok((parent.parent, parent.name))
    })
}

fn hidden_platform_root_path_component(path: &str) -> Option<&'static [u8]> {
    let trimmed = path.trim_start_matches(['\\', '/']);
    let first = trimmed
        .split(['\\', '/'])
        .find(|component| !component.is_empty())?;
    let normalized = first.trim_end_matches([' ', '.']);
    if !normalized.is_empty() && is_hidden_platform_root_metadata_name(normalized.as_bytes()) {
        Some(b".Trashes")
    } else {
        None
    }
}

fn maybe_hide_platform_root_path(path: &U16CStr) -> bool {
    let first_component = path
        .as_slice()
        .iter()
        .copied()
        .find(|&unit| unit != b'\\' as u16 && unit != b'/' as u16);
    if first_component != Some(b'.' as u16) {
        return false;
    }
    with_lossy_utf16_path(path, |path| {
        hidden_platform_root_path_component(path).is_some()
    })
}

fn maybe_hide_platform_root_entry(parent: Ino, name: &[u8]) -> bool {
    parent == ROOT_INO && is_hidden_platform_root_metadata_name(name)
}

/// Encode a symlink target as a Windows REPARSE_DATA_BUFFER (IO_REPARSE_TAG_SYMLINK).
///
/// Layout:
///   ReparseTag                  (u32) = IO_REPARSE_TAG_SYMLINK
///   ReparseDataLength           (u16)
///   Reserved                    (u16) = 0
///   SubstituteNameOffset        (u16)
///   SubstituteNameLength        (u16)
///   PrintNameOffset             (u16)
///   PrintNameLength             (u16)
///   Flags                       (u32) = SYMLINK_FLAG_RELATIVE (1)
///   PathBuffer                  (WCHAR[])
fn encode_symlink_reparse(target: &[u8]) -> Result<Vec<u8>, NTSTATUS> {
    let target_str = String::from_utf8_lossy(target);
    let win_path = target_str.replace('/', "\\");
    let utf16_units = win_path.encode_utf16().count();
    let name_bytes = utf16_units
        .checked_mul(2)
        .ok_or(STATUS_IO_REPARSE_DATA_INVALID)?;
    // 4 offsets (2B each) + flags (4B) + 2× path
    let data_len = 12usize
        .checked_add(
            name_bytes
                .checked_mul(2)
                .ok_or(STATUS_IO_REPARSE_DATA_INVALID)?,
        )
        .ok_or(STATUS_IO_REPARSE_DATA_INVALID)?;
    let total = 8usize
        .checked_add(data_len)
        .filter(|&len| len <= MAXIMUM_REPARSE_DATA_BUFFER_SIZE as usize)
        .ok_or(STATUS_IO_REPARSE_DATA_INVALID)?;
    // With the native 16 KiB limit, 20 + 4 * utf16_units allows at most
    // 4,091 units: name_bytes <= 8,182 and data_len <= 16,376 fit u16.
    // The checked arithmetic above establishes this bound before narrowing.
    let substitute_len = u16::try_from(name_bytes).map_err(|_| STATUS_IO_REPARSE_DATA_INVALID)?;
    let print_len = substitute_len;
    let data_len = u16::try_from(data_len).map_err(|_| STATUS_IO_REPARSE_DATA_INVALID)?;
    let mut buf = vec![0u8; total];

    buf[0..4].copy_from_slice(&IO_REPARSE_TAG_SYMLINK.to_le_bytes());
    buf[4..6].copy_from_slice(&data_len.to_le_bytes());
    // SubstituteNameOffset = 0 (already zero)
    buf[10..12].copy_from_slice(&substitute_len.to_le_bytes());
    buf[12..14].copy_from_slice(&substitute_len.to_le_bytes()); // PrintNameOffset
    buf[14..16].copy_from_slice(&print_len.to_le_bytes());
    buf[16..20].copy_from_slice(&1u32.to_le_bytes()); // SYMLINK_FLAG_RELATIVE

    let path_buf_offset = 20;
    for (chunk, unit) in buf[path_buf_offset..path_buf_offset + name_bytes]
        .as_chunks_mut::<2>()
        .0
        .iter_mut()
        .zip(win_path.encode_utf16())
    {
        chunk.copy_from_slice(&unit.to_le_bytes());
    }
    let print_start = path_buf_offset + name_bytes;
    buf.copy_within(path_buf_offset..path_buf_offset + name_bytes, print_start);

    Ok(buf)
}

/// Encode a symlink reparse buffer and copy it into the output buffer.
/// Returns the total reparse data length.
fn write_reparse_to_buffer(target: &[u8], buffer: &mut [u8]) -> Result<u64, NTSTATUS> {
    let encoded = encode_symlink_reparse(target)?;
    // winfsp 0.13 returns a length only on success; errors cannot carry a
    // required-size hint. WinFSP 2.1 supplies a fixed response payload capacity
    // smaller than the native reparse limit because of its response header.
    // Short buffers must fail without a partial copy or a successful length
    // larger than the bytes written.
    if buffer.len() < encoded.len() {
        return Err(STATUS_BUFFER_TOO_SMALL);
    }
    buffer[..encoded.len()].copy_from_slice(&encoded);
    Ok(encoded.len() as u64)
}

/// Decode a symlink target from a Windows REPARSE_DATA_BUFFER (IO_REPARSE_TAG_SYMLINK).
/// Returns the target as UTF-8 bytes with back-slashes converted to forward slashes.
fn decode_symlink_reparse(buffer: &[u8]) -> Option<Vec<u8>> {
    if buffer.len() < 20 {
        return None;
    }
    let tag = u32::from_le_bytes([buffer[0], buffer[1], buffer[2], buffer[3]]);
    if tag != IO_REPARSE_TAG_SYMLINK {
        return None;
    }
    let print_offset = u16::from_le_bytes([buffer[12], buffer[13]]) as usize;
    let print_len = u16::from_le_bytes([buffer[14], buffer[15]]) as usize;
    let path_buf_start = 20; // after the symlink header
    let start = path_buf_start + print_offset;
    let end = start + print_len;
    if end > buffer.len() {
        return None;
    }
    // Decode UTF-16LE
    let utf16: Vec<u16> = buffer[start..end]
        .as_chunks::<2>()
        .0
        .iter()
        .map(|c| u16::from_le_bytes([c[0], c[1]]))
        .collect();
    let s = String::from_utf16_lossy(&utf16);
    // Convert \\ back to / for internal storage
    let unix_path = s.replace('\\', "/");
    Some(unix_path.into_bytes())
}

/// Convert a Windows FILETIME (100ns intervals since 1601-01-01) to a TimeSpec.
/// Omit Windows control values and timestamps outside the VFS nanosecond range.
fn filetime_to_timespec(ft: u64) -> TimeSpec {
    if ft == 0 || ft >= u64::MAX - 1 {
        return TimeSpec::Omit;
    }
    const EPOCH_DIFF: u64 = 116_444_736_000_000_000; // 100ns intervals between 1601 and 1970
    i64::try_from(ft.saturating_sub(EPOCH_DIFF))
        .ok()
        .and_then(|intervals| intervals.checked_mul(100))
        .map_or(TimeSpec::Omit, TimeSpec::Set)
}

/// Create a binary security descriptor granting full access to Everyone.
///
/// SDDL: Owner=BUILTIN\Administrators, Group=same, DACL=Protected:
///   - Full Access for SYSTEM
///   - Full Access for BUILTIN\Administrators
///   - Full Access for Everyone
fn create_default_security_descriptor() -> std::io::Result<Vec<u8>> {
    let sddl = windows::core::w!("O:BAG:BAD:P(A;;FA;;;SY)(A;;FA;;;BA)(A;;FA;;;WD)");
    let mut psd = PSECURITY_DESCRIPTOR::default();
    // SAFETY: `sddl` is a static NUL-terminated UTF-16 string, and `psd` is a
    // writable out-pointer. On success the converter returns an initialized,
    // self-relative descriptor in a LocalAlloc buffer. Its reported length
    // covers that allocation's descriptor bytes; u8 requires no extra alignment.
    // We copy those bytes while the buffer is live and unmodified, then free
    // the original exactly once with LocalFree. On conversion failure we return
    // before reading or freeing `psd`.
    unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl, 1, // SDDL_REVISION_1
            &mut psd, None,
        )
        .map_err(|err| {
            std::io::Error::other(format!(
                "failed to create default WinFSP security descriptor from SDDL: {err}"
            ))
        })?;
        let len = GetSecurityDescriptorLength(psd) as usize;
        let bytes = std::slice::from_raw_parts(psd.0 as *const u8, len).to_vec();
        // Free the LocalAlloc'd descriptor
        windows::Win32::Foundation::LocalFree(Some(windows::Win32::Foundation::HLOCAL(
            psd.0 as *mut _,
        )));
        Ok(bytes)
    }
}

fn note_critical_vfs_error(error: &studiofs_vfs::VfsError) {
    if matches!(
        classify_vfs_error(error),
        BridgeVfsErrorKind::CriticalRuntimeFailure
    ) && matches!(
        error,
        studiofs_vfs::VfsError::Join(_) | studiofs_vfs::VfsError::ShutdownJoin(_)
    ) {
        error!(
            error = %error,
            "critical runtime failure (JoinError), requesting emergency unmount"
        );
        crate::request_shutdown();
    }
}

/// Map VfsError to WinFSP NTSTATUS error.
fn vfs_to_winfsp_err(e: studiofs_vfs::VfsError) -> winfsp::FspError {
    note_critical_vfs_error(&e);
    debug!(error = %e, "mapping VFS error to WinFSP status");
    match classify_vfs_error(&e) {
        BridgeVfsErrorKind::NotFound => winfsp::FspError::from(STATUS_OBJECT_NAME_NOT_FOUND),
        BridgeVfsErrorKind::AlreadyExists => winfsp::FspError::from(STATUS_OBJECT_NAME_COLLISION),
        BridgeVfsErrorKind::DirectoryNotEmpty => winfsp::FspError::from(STATUS_DIRECTORY_NOT_EMPTY),
        BridgeVfsErrorKind::NotDirectory => winfsp::FspError::from(STATUS_NOT_A_DIRECTORY),
        BridgeVfsErrorKind::IsDirectory => winfsp::FspError::from(STATUS_FILE_IS_A_DIRECTORY),
        BridgeVfsErrorKind::UnrecognizedVolume => {
            winfsp::FspError::from(STATUS_UNRECOGNIZED_VOLUME)
        }
        BridgeVfsErrorKind::XattrValueTooLarge => winfsp::FspError::from(STATUS_EA_TOO_LARGE),
        BridgeVfsErrorKind::InvalidInput => winfsp::FspError::from(STATUS_INVALID_PARAMETER),
        BridgeVfsErrorKind::NameTooLong => winfsp::FspError::from(STATUS_OBJECT_NAME_INVALID),
        BridgeVfsErrorKind::OperationNotSupported => winfsp::FspError::from(STATUS_NOT_SUPPORTED),
        BridgeVfsErrorKind::CrossDevice => {
            const STATUS_NOT_SAME_DEVICE: NTSTATUS = NTSTATUS(0xC000_00D4_u32 as i32);
            winfsp::FspError::from(STATUS_NOT_SAME_DEVICE)
        }
        BridgeVfsErrorKind::PermissionDenied => winfsp::FspError::from(STATUS_ACCESS_DENIED),
        BridgeVfsErrorKind::MetadataPersistenceDegraded => {
            winfsp::FspError::from(STATUS_IO_DEVICE_ERROR)
        }
        BridgeVfsErrorKind::TimedOut => winfsp::FspError::from(STATUS_IO_TIMEOUT),
        BridgeVfsErrorKind::RepairRequired => winfsp::FspError::from(STATUS_DISK_CORRUPT_ERROR),
        BridgeVfsErrorKind::RemoteUnavailable => winfsp::FspError::from(STATUS_BAD_NETWORK_PATH),
        BridgeVfsErrorKind::InsufficientResources => {
            winfsp::FspError::from(STATUS_INSUFFICIENT_RESOURCES)
        }
        BridgeVfsErrorKind::ReadOnlyFilesystem => {
            winfsp::FspError::from(STATUS_MEDIA_WRITE_PROTECTED)
        }
        BridgeVfsErrorKind::FileTooLarge => winfsp::FspError::from(STATUS_FILE_TOO_LARGE),
        BridgeVfsErrorKind::StorageFull => winfsp::FspError::from(STATUS_DISK_FULL),
        BridgeVfsErrorKind::DataCorruption => winfsp::FspError::from(STATUS_DATA_ERROR),
        BridgeVfsErrorKind::Retryable => {
            match &e {
                studiofs_vfs::VfsError::WouldBlock => debug!("vfs lock conflict: {e}"),
                studiofs_vfs::VfsError::RemoteContentPending => {
                    debug!("vfs remote content pending: {e}")
                }
                _ => debug!("retryable vfs error: {e}"),
            }
            winfsp::FspError::from(STATUS_UNSUCCESSFUL)
        }
        BridgeVfsErrorKind::CriticalRuntimeFailure => winfsp::FspError::from(STATUS_UNSUCCESSFUL),
        BridgeVfsErrorKind::GenericFailure => {
            if matches!(e, studiofs_vfs::VfsError::Meta(_)) {
                error!("metadata error: {e}");
            } else {
                error!("vfs error: {e}");
            }
            winfsp::FspError::from(STATUS_UNSUCCESSFUL)
        }
    }
}

fn pre_write_size_for_winfsp_write(
    vfs: &StudioVfs,
    ino: Ino,
    write_to_eof: bool,
    constrained_io: bool,
) -> winfsp::Result<Option<u64>> {
    if !(write_to_eof || constrained_io) {
        return Ok(None);
    }
    vfs.peek_dirty_attr(ino)
        .map(Ok)
        .unwrap_or_else(|| vfs.getattr(ino))
        .map(|attr| Some(attr.size))
        .map_err(vfs_to_winfsp_err)
}

fn is_benign_cleanup_delete_error(e: &studiofs_vfs::VfsError, deleting_dir: bool) -> bool {
    match classify_vfs_error(e) {
        BridgeVfsErrorKind::NotFound => true,
        BridgeVfsErrorKind::NotDirectory => deleting_dir,
        BridgeVfsErrorKind::IsDirectory => !deleting_dir,
        _ => false,
    }
}

fn encode_entry_name_utf16_lossy(entry_name: &[u8], out: &mut Vec<u16>) -> bool {
    const REPLACEMENT_CHAR: u16 = 0xFFFD;
    out.clear();
    let mut had_invalid_utf8 = false;
    let mut rest = entry_name;

    while !rest.is_empty() {
        match std::str::from_utf8(rest) {
            Ok(valid) => {
                out.extend(valid.encode_utf16());
                break;
            }
            Err(err) => {
                had_invalid_utf8 = true;
                let valid_up_to = err.valid_up_to();
                if valid_up_to > 0 {
                    // SAFETY: `valid_up_to` is guaranteed by `Utf8Error` to mark
                    // the end of the valid UTF-8 prefix. The slice `&rest[..valid_up_to]`
                    // contains only valid UTF-8 bytes by contract of `from_utf8`'s error.
                    let valid = unsafe { std::str::from_utf8_unchecked(&rest[..valid_up_to]) };
                    out.extend(valid.encode_utf16());
                }

                // Invalid sequence maps to U+FFFD in lossy conversion semantics.
                out.push(REPLACEMENT_CHAR);

                let skip = err.error_len().unwrap_or(1);
                if valid_up_to + skip > rest.len() {
                    break;
                }
                rest = &rest[valid_up_to + skip..];
            }
        }
    }

    had_invalid_utf8
}

// ─── FileSystemContext ───────────────────────────────────────────────────────

/// The WinFSP filesystem context — holds VFS and tokio runtime.
pub struct StudioFsContext {
    vfs: Arc<StudioVfs>,
    /// The mount-time volume label; changing it requires recreating this context.
    volume_label: String,
    rt: Handle,
    metadata_cache_policy: WinfspMetadataCachePolicy,
    /// Rejects every WinFSP mutation admission for a snapshot-backed context.
    read_only: bool,
    /// Cached binary security descriptor (Everyone = Full Access).
    default_sd: Vec<u8>,
    /// Pending kernel cache invalidation queue (shared with
    /// `WinfspKernelInvalidator` so metadata refresh events can enqueue inodes
    /// and the WinFSP timer can drain them).
    invalidation_queue: Arc<WinfspInvalidationQueue>,
    /// Lifecycle barrier for async read/write/readdir futures spawned by
    /// WinFSP after their native callbacks return STATUS_PENDING.
    async_callback_tracker: Arc<WinfspAsyncCallbackTracker>,
    callback_barrier_state: CallbackBarrierState,
    directory_snapshot_cache: Arc<DirectorySnapshotCache>,
    directory_slots: Arc<tokio::sync::Semaphore>,
    /// Upper bound for one synchronous WinFSP flush callback wait.
    flush_callback_timeout: Duration,
    #[cfg(test)]
    _test_runtime: Option<Arc<tokio::runtime::Runtime>>,
}

impl StudioFsContext {
    /// Creates a WinFSP filesystem context backed by the provided [`StudioVfs`]
    /// and tokio runtime [`Handle`].
    ///
    /// The `invalidation_queue` is shared with [`WinfspKernelInvalidator`] so
    /// metadata refresh events can enqueue inode numbers and the WinFSP notify
    /// timer can drain and emit change notifications.
    pub fn new(
        vfs: Arc<StudioVfs>,
        rt: Handle,
        invalidation_queue: Arc<WinfspInvalidationQueue>,
    ) -> std::io::Result<Self> {
        Self::new_with_read_only(
            vfs,
            rt,
            invalidation_queue,
            false,
            WinfspMetadataCachePolicy::default(),
        )
    }

    pub(crate) fn new_with_cache_policy(
        vfs: Arc<StudioVfs>,
        rt: Handle,
        invalidation_queue: Arc<WinfspInvalidationQueue>,
        metadata_cache_policy: WinfspMetadataCachePolicy,
    ) -> std::io::Result<Self> {
        Self::new_with_read_only(vfs, rt, invalidation_queue, false, metadata_cache_policy)
    }

    /// Creates a WinFSP filesystem context that admits reads only.
    pub fn new_read_only(
        vfs: Arc<StudioVfs>,
        rt: Handle,
        invalidation_queue: Arc<WinfspInvalidationQueue>,
    ) -> std::io::Result<Self> {
        Self::new_with_read_only(
            vfs,
            rt,
            invalidation_queue,
            true,
            WinfspMetadataCachePolicy::default(),
        )
    }

    pub(crate) fn new_read_only_with_cache_policy(
        vfs: Arc<StudioVfs>,
        rt: Handle,
        invalidation_queue: Arc<WinfspInvalidationQueue>,
        metadata_cache_policy: WinfspMetadataCachePolicy,
    ) -> std::io::Result<Self> {
        Self::new_with_read_only(vfs, rt, invalidation_queue, true, metadata_cache_policy)
    }

    fn new_with_read_only(
        vfs: Arc<StudioVfs>,
        rt: Handle,
        invalidation_queue: Arc<WinfspInvalidationQueue>,
        read_only: bool,
        metadata_cache_policy: WinfspMetadataCachePolicy,
    ) -> std::io::Result<Self> {
        ensure_winfsp_runtime_loaded()?;
        let default_sd = create_default_security_descriptor()?;
        let volume_label = load_volume_label(&vfs);
        vfs.enable_winfsp_read_metrics();
        Ok(Self {
            vfs,
            volume_label,
            rt,
            metadata_cache_policy,
            read_only,
            default_sd,
            invalidation_queue,
            async_callback_tracker: Arc::new(WinfspAsyncCallbackTracker::new()),
            callback_barrier_state: CallbackBarrierState::new(),
            directory_snapshot_cache: Arc::default(),
            directory_slots: Arc::new(tokio::sync::Semaphore::new(
                crate::default_dispatcher_threads() as usize,
            )),
            flush_callback_timeout: winfsp_flush_callback_timeout(),
            #[cfg(test)]
            _test_runtime: None,
        })
    }

    #[cfg(test)]
    /// Creates a WinFSP filesystem context for tests.
    ///
    /// Unlike [`Self::new`], this constructor retains the provided tokio
    /// [`Runtime`] so it remains alive for the duration of the test.
    pub fn new_for_tests(
        vfs: Arc<StudioVfs>,
        rt: Arc<tokio::runtime::Runtime>,
        invalidation_queue: Arc<WinfspInvalidationQueue>,
        read_only: bool,
    ) -> Self {
        Self::new_for_tests_with_cache_policy(
            vfs,
            rt,
            invalidation_queue,
            read_only,
            WinfspMetadataCachePolicy::default(),
        )
    }

    #[cfg(test)]
    pub(crate) fn new_for_tests_with_cache_policy(
        vfs: Arc<StudioVfs>,
        rt: Arc<tokio::runtime::Runtime>,
        invalidation_queue: Arc<WinfspInvalidationQueue>,
        read_only: bool,
        metadata_cache_policy: WinfspMetadataCachePolicy,
    ) -> Self {
        ensure_winfsp_runtime_loaded_or_panic();
        let default_sd =
            create_default_security_descriptor().expect("default WinFSP security descriptor");
        let volume_label = load_volume_label(&vfs);
        vfs.enable_winfsp_read_metrics();
        Self {
            vfs,
            volume_label,
            rt: rt.handle().clone(),
            metadata_cache_policy,
            read_only,
            default_sd,
            invalidation_queue,
            async_callback_tracker: Arc::new(WinfspAsyncCallbackTracker::new()),
            callback_barrier_state: CallbackBarrierState::new(),
            directory_snapshot_cache: Arc::default(),
            directory_slots: Arc::new(tokio::sync::Semaphore::new(
                crate::default_dispatcher_threads() as usize,
            )),
            flush_callback_timeout: winfsp_flush_callback_timeout(),
            _test_runtime: Some(rt),
        }
    }

    pub(crate) fn async_callback_tracker(&self) -> Arc<WinfspAsyncCallbackTracker> {
        Arc::clone(&self.async_callback_tracker)
    }

    fn ensure_writable(&self) -> winfsp::Result<()> {
        if self.read_only {
            return Err(winfsp::FspError::from(STATUS_ACCESS_DENIED));
        }
        Ok(())
    }

    fn should_disable_os_cache_for_handle(
        &self,
        handle: &StudioFileHandle,
        truncates_on_open: bool,
        create_options: u32,
        file_attributes: FILE_FLAGS_AND_ATTRIBUTES,
    ) -> bool {
        if (!handle.is_dir
            && self.vfs.file_data_cache_participation(handle.ino) == OsCacheParticipation::Disabled)
            || !self
                .metadata_cache_policy
                .allows_read_only_admission(&self.vfs)
        {
            return true;
        }
        should_disable_winfsp_file_cache(
            handle.is_dir,
            handle.open_flags,
            truncates_on_open,
            create_options,
            file_attributes,
        )
    }

    #[cfg(test)]
    fn has_deferred_cleanup_hint(&self, ino: Ino) -> bool {
        self.callback_barrier_state.has_deferred_cleanup_hint(ino)
    }

    #[cfg(test)]
    fn flush_gate_count(&self) -> usize {
        self.callback_barrier_state.flush_gate_count()
    }

    fn handle_drain(&self) -> WinfspHandleDrainFacade<'_> {
        WinfspHandleDrainFacade::new(self)
    }

    #[cfg(test)]
    fn run_cleanup_non_delete_callback(&self, ino: Ino, fh: u64) {
        self.handle_drain().cleanup_non_delete(ino, fh);
    }

    fn remove_orphaned_directory_child(
        &self,
        parent_ino: Ino,
        name: &[u8],
        dentry_kind: FileType,
    ) -> winfsp::Result<bool> {
        let removal = match dentry_kind {
            FileType::Directory => self.vfs.rmdir(parent_ino, name).or_else(|err| match err {
                studiofs_vfs::VfsError::Meta(MetaError::NotADirectory(_)) => {
                    self.vfs.unlink(parent_ino, name)
                }
                _ => Err(err),
            }),
            _ => self.vfs.unlink(parent_ino, name).or_else(|err| match err {
                studiofs_vfs::VfsError::Meta(MetaError::IsADirectory(_)) => {
                    self.vfs.rmdir(parent_ino, name)
                }
                _ => Err(err),
            }),
        };

        match removal {
            Ok(()) => Ok(true),
            Err(studiofs_vfs::VfsError::Meta(MetaError::EntryNotFound { .. }))
            | Err(studiofs_vfs::VfsError::Meta(MetaError::InodeNotFound(_))) => Ok(true),
            Err(err) => Err(vfs_to_winfsp_err(err)),
        }
    }

    fn heal_directory_orphans_for_delete(&self, dir_ino: Ino) -> winfsp::Result<usize> {
        if self.vfs.is_synthesized_ignored_ino(dir_ino)
            || self
                .vfs
                .is_scratch_inode(dir_ino)
                .map_err(vfs_to_winfsp_err)?
        {
            return Ok(0);
        }
        let meta = self.vfs.meta();
        let entries = meta
            .readdir(dir_ino)
            .map_err(|err| vfs_to_winfsp_err(studiofs_vfs::VfsError::Meta(err)))?;
        let mut healed = 0usize;

        for entry in entries {
            match meta.get_attr(entry.ino) {
                Ok(_) => {}
                Err(MetaError::InodeNotFound(_)) => {
                    if self.remove_orphaned_directory_child(dir_ino, &entry.name, entry.kind)? {
                        healed += 1;
                    }
                }
                Err(err) => return Err(vfs_to_winfsp_err(studiofs_vfs::VfsError::Meta(err))),
            }
        }

        Ok(healed)
    }
    fn run_flush_callback(&self, ino: Ino, fh: u64) -> studiofs_vfs::VfsResult<()> {
        self.handle_drain().flush(ino, fh)
    }

    fn run_close_callback(&self, ino: Ino, fh: u64) {
        self.handle_drain().close(ino, fh);
    }

    fn check_directory_read(&self, ino: Ino) -> winfsp::Result<()> {
        self.vfs
            .check_snapshot_directory(ino)
            .map_err(vfs_to_winfsp_err)
    }

    fn open_file_handle_for_attr(
        &self,
        attr: &InodeAttr,
        open_flags: OpenFlags,
        trunc: bool,
        write_local_sync_policy: LocalSyncPolicy,
        read_ahead_owner: ReadAheadOwner,
    ) -> winfsp::Result<StudioFileHandle> {
        let is_dir = attr.kind == FileType::Directory;
        let fh = if self.vfs.is_runtime_stats_file_ino(attr.ino) {
            if open_flags.contains(OpenFlags::WRONLY)
                || open_flags.contains(OpenFlags::RDWR)
                || trunc
            {
                return Err(winfsp::FspError::from(STATUS_ACCESS_DENIED));
            }
            0
        } else if is_dir {
            0
        } else {
            self.vfs
                .open_file_with_read_ahead_owner(attr.ino, open_flags, trunc, read_ahead_owner)
                .map_err(vfs_to_winfsp_err)?
        };
        let handle = StudioFileHandle::new_with_local_sync_policy(
            attr.ino,
            is_dir,
            fh,
            open_flags,
            write_local_sync_policy,
        );
        if self.vfs.is_runtime_stats_file_ino(attr.ino) {
            Ok(handle.with_runtime_stats_snapshot(self.vfs.runtime_stats_file_text().into_bytes()))
        } else {
            Ok(handle)
        }
    }

    fn release_unreturned_handle(&self, handle: &StudioFileHandle) {
        if handle.is_dir || handle.fh == 0 {
            return;
        }
        let vfs = self.vfs.clone();
        let fh = handle.fh;
        let callback = self.async_callback_tracker.enter_task();
        self.rt.spawn(async move {
            let _callback = callback;
            let _ = vfs.release_fh(fh).await;
        });
    }

    // WinFSP overwrite opens need an allocated VFS handle first: the truncate
    // must update the same open-file view used by the following writes.
    fn truncate_open_handle_after_open(
        &self,
        handle: &StudioFileHandle,
        file_info: &mut OpenFileInfo,
    ) -> winfsp::Result<()> {
        let attr = self
            .vfs
            .setattr_with_handle(Some(handle.fh), handle.ino, SetattrArgs::size_only(0))
            .map_err(vfs_to_winfsp_err)?;
        Self::write_open_file_info(file_info, &attr);
        Ok(())
    }

    fn write_open_file_info(out: &mut OpenFileInfo, attr: &InodeAttr) {
        *out.as_mut() = attr_to_file_info(attr);
    }

    fn write_file_info(out: &mut FileInfo, attr: &InodeAttr) {
        *out = attr_to_file_info(attr);
    }

    fn resolve_create_callback_plan(
        &self,
        file_name: &U16CStr,
        create_options: u32,
        granted_access: FILE_ACCESS_RIGHTS,
        file_attributes: FILE_FLAGS_AND_ATTRIBUTES,
        extra_buffer: Option<&[u8]>,
        extra_buffer_is_reparse_point: bool,
    ) -> winfsp::Result<CreateCallbackPlan> {
        let create_options = current_winfsp_create_options(create_options);
        let (parent_ino, name) = resolve_parent(&self.vfs, file_name)?;
        Ok(CreateCallbackPlan {
            parent_ino,
            name,
            create_options,
            file_attributes,
            open_flags: open_flags_from_access(granted_access, create_options),
            read_ahead_owner: read_ahead_owner_for_winfsp_handle(granted_access),
            write_local_sync_policy: write_local_sync_policy_from_create_parameters(
                create_options,
                file_attributes,
            ),
            kind: resolve_create_callback_kind(
                create_options,
                extra_buffer,
                extra_buffer_is_reparse_point,
            ),
        })
    }

    fn execute_create_callback_plan(
        &self,
        plan: CreateCallbackPlan,
        file_info: &mut OpenFileInfo,
    ) -> winfsp::Result<StudioFileHandle> {
        let opens_symlink = matches!(plan.kind, CreateCallbackKind::Symlink(_));
        let open_existing_on_collision = matches!(plan.kind, CreateCallbackKind::RegularFile)
            && should_open_existing_on_create_collision(plan.create_options);
        let attr = match &plan.kind {
            CreateCallbackKind::Symlink(target) => self
                .vfs
                .symlink(plan.parent_ino, &plan.name, target, 0, 0)
                .map_err(vfs_to_winfsp_err)?,
            CreateCallbackKind::Directory => self
                .vfs
                .mkdir_with_deferred_metadata_admission(
                    plan.parent_ino,
                    &plan.name,
                    0,
                    0,
                    DEFAULT_DIR_MODE,
                    &self.rt,
                )
                .map_err(vfs_to_winfsp_err)?,
            CreateCallbackKind::RegularFile => {
                match self.vfs.create_with_deferred_metadata_admission(
                    plan.parent_ino,
                    &plan.name,
                    0,
                    0,
                    DEFAULT_FILE_MODE,
                    &self.rt,
                ) {
                    Ok(attr) => attr,
                    Err(VfsError::Meta(MetaError::EntryExists { .. }))
                        if open_existing_on_collision =>
                    {
                        self.vfs
                            .lookup(plan.parent_ino, &plan.name)
                            .map_err(vfs_to_winfsp_err)?
                    }
                    Err(error) => return Err(vfs_to_winfsp_err(error)),
                }
            }
        };
        Self::write_open_file_info(file_info, &attr);
        if opens_symlink {
            Ok(StudioFileHandle::new_with_local_sync_policy(
                attr.ino,
                false,
                0,
                plan.open_flags,
                plan.write_local_sync_policy,
            ))
        } else {
            let truncates_on_open =
                should_truncate_existing_file_on_open(plan.create_options, plan.open_flags);
            let handle = PendingStudioFileHandle::new(
                self,
                self.open_file_handle_for_attr(
                    &attr,
                    plan.open_flags,
                    false,
                    plan.write_local_sync_policy,
                    plan.read_ahead_owner,
                )?,
            );
            if truncates_on_open
                && let Err(error) = self.truncate_open_handle_after_open(handle.handle(), file_info)
            {
                return Err(error);
            }
            Ok(handle.into_inner())
        }
    }

    fn execute_basic_info_callback(
        &self,
        ino: Ino,
        args: SetattrArgs,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        let attr = self.vfs.setattr(ino, args).map_err(vfs_to_winfsp_err)?;
        Self::write_file_info(file_info, &attr);
        Ok(())
    }

    fn execute_file_size_callback(
        &self,
        handle: &StudioFileHandle,
        action: FileSizeCallbackAction,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        let (fh, ino) = (handle.fh, handle.ino);
        let attr = match action {
            FileSizeCallbackAction::KeepLogicalSize => {
                self.vfs
                    .reject_external_mutation(ino)
                    .map_err(vfs_to_winfsp_err)?;
                self.vfs.getattr(ino).map_err(vfs_to_winfsp_err)?
            }
            FileSizeCallbackAction::SetLogicalSize(new_size) => self
                .vfs
                .setattr_with_handle(Some(fh), ino, SetattrArgs::size_only(new_size))
                .map_err(vfs_to_winfsp_err)?,
        };
        Self::write_file_info(file_info, &attr);
        Ok(())
    }

    fn resolve_rename_callback_plan(
        &self,
        file_name: &U16CStr,
        new_file_name: &U16CStr,
    ) -> winfsp::Result<RenameCallbackPlan> {
        let (old_parent, old_name) = resolve_parent(&self.vfs, file_name)?;
        let (new_parent, new_name) = resolve_parent(&self.vfs, new_file_name)?;
        Ok(RenameCallbackPlan {
            old_parent,
            old_name,
            new_parent,
            new_name,
        })
    }

    /// Copy the cached security descriptor into the provided buffer.
    /// Returns the full SD length (even if the buffer was smaller).
    fn copy_sd_to_buffer(&self, buf: Option<&mut [c_void]>) -> u64 {
        let sd = &self.default_sd;
        if let Some(buf) = buf {
            let copy_len = sd.len().min(buf.len());
            // SAFETY: `sd` is initialized for `copy_len` bytes. WinFSP supplies
            // `buf` as an exclusive output buffer; c_void occupies one byte, so
            // its length bounds this write and its pointer is aligned for u8.
            // The output buffer cannot overlap the separately owned `default_sd`
            // allocation borrowed through `self`, and both remain live here.
            unsafe {
                std::ptr::copy_nonoverlapping(sd.as_ptr(), buf.as_mut_ptr() as *mut u8, copy_len);
            }
        }
        sd.len() as u64
    }

    /// Spawn an async future on the tokio runtime and block until it completes.
    ///
    /// Unlike `Runtime::block_on()`, this runs the future on a tokio worker
    /// thread (where the IO reactor is guaranteed to be running), then delivers
    /// the result via a sync channel.  The WinFSP dispatch thread only blocks
    /// on the channel --- it does NOT participate in polling the future.
    ///
    /// This is important because WinFSP uses IOCP with a limited concurrency.
    /// `block_on` makes the current thread drive the future, which can interact
    /// poorly with the tokio IO reactor when called from non-runtime threads.
    /// The mounted read/write/readdir hot path uses `AsyncFileSystemContext`
    /// instead. This helper remains for synchronous WinFSP callbacks such as
    /// create/open/flush/close and for unit tests that call the sync trait
    /// surface directly.
    /// Expected operational failures must be propagated as `Result`, not panics.
    fn spawn_wait<F, T>(&self, f: F) -> T
    where
        F: std::future::Future<Output = T> + Send + 'static,
        T: SpawnWaitFallback + Send + 'static,
    {
        // Park the WinFSP thread until the runtime worker finishes.
        finish_spawn_wait(self.spawn_for_wait(f).recv().ok())
    }

    /// Like [`Self::spawn_wait`], but gives up after `flush_callback_timeout`
    /// and fails the flush with `ErrorKind::TimedOut` (`STATUS_IO_TIMEOUT`).
    ///
    /// The future keeps running to completion on the runtime; its late result
    /// is dropped because the receiver is gone. Only futures that own all their
    /// inputs may use this: never pass a borrowed WinFSP buffer here.
    fn spawn_wait_flush<F, T>(&self, f: F) -> studiofs_vfs::VfsResult<T>
    where
        F: std::future::Future<Output = studiofs_vfs::VfsResult<T>> + Send + 'static,
        T: Send + 'static,
    {
        let timeout = self.flush_callback_timeout;
        let started = std::time::Instant::now();
        match self.spawn_for_wait(f).recv_timeout(timeout) {
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                error!(
                    timeout_ms = timeout.as_millis(),
                    elapsed_ms = started.elapsed().as_millis(),
                    "WinFSP flush task exceeded its wait bound; failing the flush while the task finishes in the background"
                );
                Err(studiofs_vfs::VfsError::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("WinFSP flush timed out after {} ms", timeout.as_millis()),
                )))
            }
            other => finish_spawn_wait(other.ok()),
        }
    }

    fn spawn_for_wait<F, T>(&self, f: F) -> std::sync::mpsc::Receiver<std::thread::Result<T>>
    where
        F: std::future::Future<Output = T> + Send + 'static,
        T: SpawnWaitFallback + Send + 'static,
    {
        let (tx, rx) = std::sync::mpsc::sync_channel::<std::thread::Result<T>>(1);
        // Keep an abandoned bounded wait visible to the shutdown drain.
        let callback = self.async_callback_tracker.enter_task();
        self.rt.spawn(async move {
            let result = std::panic::AssertUnwindSafe(f).catch_unwind().await;
            // Leave the tracker before sending, so a caller that receives this
            // result already sees the task as finished. Shutdown still waits for
            // abandoned tasks because the guard lives until this point.
            drop(callback);
            // A bounded waiter may already be gone; nobody else reports a late result.
            match tx.send(result) {
                Ok(()) => {}
                Err(std::sync::mpsc::SendError(Ok(late))) => late.report_abandoned(),
                Err(std::sync::mpsc::SendError(Err(payload))) => {
                    error!(
                        panic = %panic_payload_message(payload.as_ref()),
                        "abandoned WinFSP callback task panicked"
                    );
                    crate::request_shutdown();
                }
            }
        });
        rx
    }
}

fn finish_spawn_wait<T: SpawnWaitFallback>(result: Option<std::thread::Result<T>>) -> T {
    match result {
        Some(Ok(result)) => result,
        Some(Err(payload)) => {
            error!(
                panic = %panic_payload_message(payload.as_ref()),
                "WinFSP callback task panicked"
            );
            crate::request_shutdown();
            T::task_panic_fallback()
        }
        None => {
            error!("WinFSP callback task terminated before returning a result");
            crate::request_shutdown();
            T::task_panic_fallback()
        }
    }
}

fn winfsp_flush_callback_timeout() -> Duration {
    Duration::from_millis(u64::from(crate::parse_positive_u32_env(
        "STUDIOFS_WINFSP_FLUSH_CALLBACK_TIMEOUT_MS",
        30_000,
    )))
}

mod directory_reader;

impl FileSystemContext for StudioFsContext {
    type FileContext = StudioFileHandle;

    fn get_security_by_name(
        &self,
        file_name: &U16CStr,
        security_descriptor: Option<&mut [c_void]>,
        resolve_reparse_points: impl FnOnce(&U16CStr) -> Option<FileSecurity>,
    ) -> winfsp::Result<FileSecurity> {
        trace!(target: "studiofs_winfsp::metadata_baseline::get_security_by_name", "callback entry");
        if maybe_hide_platform_root_path(file_name) {
            return Err(winfsp::FspError::from(STATUS_OBJECT_NAME_NOT_FOUND));
        }
        if let Some(security) = resolve_reparse_points(file_name) {
            return Ok(security);
        }

        let attr = resolve_path(&self.vfs, file_name)?;
        let file_attributes = compute_file_attributes(&attr);
        let sd_len = self.copy_sd_to_buffer(security_descriptor);

        Ok(FileSecurity {
            // Only the resolver returns a reparse index; this branch returns attributes.
            reparse: false,
            sz_security_descriptor: sd_len,
            attributes: file_attributes,
        })
    }

    fn get_security(
        &self,
        _context: &Self::FileContext,
        security_descriptor: Option<&mut [c_void]>,
    ) -> winfsp::Result<u64> {
        Ok(self.copy_sd_to_buffer(security_descriptor))
    }

    fn open(
        &self,
        file_name: &U16CStr,
        create_options: u32,
        granted_access: FILE_ACCESS_RIGHTS,
        file_info: &mut OpenFileInfo,
    ) -> winfsp::Result<Self::FileContext> {
        trace!(target: "studiofs_winfsp::metadata_baseline::open", "callback entry");
        let open_flags = open_flags_from_access(granted_access, create_options);
        let raw_create_options = current_winfsp_create_options(create_options);
        let trunc = should_truncate_existing_file_on_open(raw_create_options, open_flags);
        if self.read_only && (open_flags.write_access_requested() || trunc) {
            return Err(winfsp::FspError::from(STATUS_ACCESS_DENIED));
        }
        if maybe_hide_platform_root_path(file_name) {
            return Err(winfsp::FspError::from(STATUS_OBJECT_NAME_NOT_FOUND));
        }
        // WinFSP skips SetDelete for delete-on-close. Cleanup cannot
        // report a failure. DELETE alone is also used for ordinary opens.
        let delete_on_close = raw_create_options & FILE_DELETE_ON_CLOSE_OPTION != 0;
        let destructive =
            projected::destructive(create_disposition_from_create_options(raw_create_options));
        let attr = if (delete_on_close || destructive || open_flags.write_access_requested())
            && !is_runtime_stats_windows_path(file_name)
        {
            with_lossy_utf16_path(file_name, |path| {
                self.vfs
                    .namespace_resolver(NamespacePathStyle::Windows)
                    .resolve_path_for_write_open(path, delete_on_close || destructive)
                    .map_err(vfs_to_winfsp_err)
            })?
        } else {
            resolve_path(&self.vfs, file_name)?
        };
        if delete_on_close {
            self.vfs
                .enforce_retained_view_delete_access(attr.ino)
                .map_err(vfs_to_winfsp_err)?;
        }
        // FILE_LIST_DIRECTORY shares the FILE_READ_DATA bit. OpenFlags alone
        // cannot distinguish a list request from an attributes-only stat.
        if attr.kind == FileType::Directory && granted_access & FILE_READ_DATA_ACCESS != 0 {
            self.check_directory_read(attr.ino)?;
        }
        let write_local_sync_policy =
            write_local_sync_policy_from_create_options(raw_create_options);
        Self::write_open_file_info(file_info, &attr);
        let mut handle = PendingStudioFileHandle::new(
            self,
            self.open_file_handle_for_attr(
                &attr,
                open_flags,
                false,
                write_local_sync_policy,
                read_ahead_owner_for_winfsp_handle(granted_access),
            )?,
        );
        if trunc
            && let Err(error) = self.truncate_open_handle_after_open(handle.handle(), file_info)
        {
            return Err(error);
        }
        let disable_os_cache =
            self.should_disable_os_cache_for_handle(handle.handle(), trunc, raw_create_options, 0);
        handle.handle_mut().set_disable_os_cache(disable_os_cache);
        // Uncached readers (FILE_FLAG_NO_BUFFERING) get no
        // cache-manager read-ahead; overlap their disk reads in the VFS instead.
        if disable_os_cache && !handle.handle().is_dir && !open_flags.allows_write() {
            self.vfs.enable_sequential_ram_readahead(handle.handle().fh);
        }
        self.vfs.note_winfsp_os_cache_open(disable_os_cache);
        set_current_winfsp_open_disable_cache(disable_os_cache);

        debug!(
            ino = attr.ino,
            fh = handle.handle().fh,
            is_dir = handle.handle().is_dir,
            open_flags = open_flags.bits(),
            create_options,
            raw_create_options,
            trunc,
            disable_os_cache,
            "open"
        );
        Ok(handle.into_inner())
    }

    fn close(&self, context: Self::FileContext) {
        trace!(target: "studiofs_winfsp::metadata_baseline::close", "callback entry");
        if winfsp_read_cache_diagnostics_enabled() {
            let (read_callbacks, read_callback_bytes) = context.read_callback_snapshot();
            let coherence = self.vfs.coherence_health_snapshot();
            info!(
                ino = context.ino,
                fh = context.fh,
                is_dir = context.is_dir,
                open_flags = context.open_flags.bits(),
                disable_os_cache = context.disable_os_cache,
                read_callbacks,
                read_callback_bytes,
                coherence_state = ?coherence.state,
                coherence_reason = ?coherence.reason,
                applied_boundary = coherence.applied_boundary,
                covered_boundary = coherence.covered_boundary,
                pending_delivery_age_ms = coherence.pending_delivery_age_ms,
                "winfsp read cache diagnostics"
            );
        }
        debug!(ino = context.ino, fh = context.fh, "close");
        self.run_close_callback(context.ino, context.fh);
        drop(context);
    }

    fn create(
        &self,
        file_name: &U16CStr,
        create_options: u32,
        granted_access: FILE_ACCESS_RIGHTS,
        file_attributes: FILE_FLAGS_AND_ATTRIBUTES,
        _security_descriptor: Option<&[c_void]>,
        _allocation_size: u64,
        extra_buffer: Option<&[u8]>,
        extra_buffer_is_reparse_point: bool,
        file_info: &mut OpenFileInfo,
    ) -> winfsp::Result<Self::FileContext> {
        self.ensure_writable()?;
        if is_runtime_stats_windows_path(file_name) {
            let create_options = current_winfsp_create_options(create_options);
            let disposition = create_disposition_from_create_options(create_options);
            if (create_options & FILE_DIRECTORY_FILE_OPTION) != 0 {
                return Err(winfsp::FspError::from(STATUS_NOT_A_DIRECTORY));
            }
            if disposition == FILE_CREATE_DISPOSITION {
                return Err(winfsp::FspError::from(STATUS_OBJECT_NAME_COLLISION));
            }
            if matches!(
                disposition,
                FILE_SUPERSEDE_DISPOSITION
                    | FILE_OVERWRITE_DISPOSITION
                    | FILE_OVERWRITE_IF_DISPOSITION
            ) {
                return Err(winfsp::FspError::from(STATUS_ACCESS_DENIED));
            }
            let open_flags = open_flags_from_access(granted_access, create_options);
            let attr = self.vfs.runtime_stats_file_attr();
            Self::write_open_file_info(file_info, &attr);
            let mut handle = self.open_file_handle_for_attr(
                &attr,
                open_flags,
                false,
                write_local_sync_policy_from_create_parameters(create_options, file_attributes),
                ReadAheadOwner::Vfs,
            )?;
            handle.set_disable_os_cache(true);
            self.vfs.note_winfsp_os_cache_open(true);
            set_current_winfsp_open_disable_cache(true);
            return Ok(handle);
        }
        if maybe_hide_platform_root_path(file_name) {
            return Err(winfsp::FspError::from(STATUS_OBJECT_NAME_NOT_FOUND));
        }
        let plan = self.resolve_create_callback_plan(
            file_name,
            create_options,
            granted_access,
            file_attributes,
            extra_buffer,
            extra_buffer_is_reparse_point,
        )?;
        let raw_create_options = plan.create_options;
        let file_attributes = plan.file_attributes;
        let truncates_on_open =
            should_truncate_existing_file_on_open(raw_create_options, plan.open_flags);
        let mut handle = self.execute_create_callback_plan(plan, file_info)?;
        let disable_os_cache = self.should_disable_os_cache_for_handle(
            &handle,
            truncates_on_open,
            raw_create_options,
            file_attributes,
        );
        handle.set_disable_os_cache(disable_os_cache);
        self.vfs.note_winfsp_os_cache_open(disable_os_cache);
        set_current_winfsp_open_disable_cache(disable_os_cache);

        debug!(
            ino = handle.ino,
            is_dir = handle.is_dir,
            fh = handle.fh,
            open_flags = handle.open_flags.bits(),
            raw_create_options,
            truncates_on_open,
            disable_os_cache,
            "create {:?}",
            file_name.to_string_lossy()
        );
        Ok(handle)
    }

    fn get_file_info(
        &self,
        context: &Self::FileContext,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        trace!(target: "studiofs_winfsp::metadata_baseline::get_file_info", "callback entry");
        if self.vfs.is_runtime_stats_file_ino(context.ino) {
            *file_info = attr_to_file_info(&self.vfs.runtime_stats_file_attr());
            return Ok(());
        }
        let attr = self
            .vfs
            .peek_dirty_attr(context.ino)
            .map(Ok)
            .unwrap_or_else(|| self.vfs.getattr(context.ino))
            .map_err(vfs_to_winfsp_err)?;
        trace!(ino = context.ino, size = attr.size, "get_file_info");
        *file_info = attr_to_file_info(&attr);
        Ok(())
    }

    fn write(
        &self,
        context: &Self::FileContext,
        mut buffer: &[u8],
        offset: u64,
        write_to_eof: bool,
        constrained_io: bool,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<u32> {
        self.ensure_writable()?;
        self.vfs
            .reject_external_mutation(context.ino)
            .map_err(vfs_to_winfsp_err)?;
        self.vfs.note_winfsp_write_callback();
        let callback_started = Instant::now();
        // Resolve actual write offset.  Prefer the in-memory dirty attr (free)
        // and fall back to the full getattr only when there is no dirty state.
        let pre_write_size =
            pre_write_size_for_winfsp_write(&self.vfs, context.ino, write_to_eof, constrained_io)?;
        let actual_offset = if write_to_eof {
            pre_write_size.unwrap_or(offset)
        } else {
            offset
        };

        // Constrained I/O: paging writes must not extend the file beyond its current size
        if constrained_io && let Some(fsize) = pre_write_size {
            if actual_offset >= fsize {
                return Ok(0);
            }
            let max_len = (fsize - actual_offset) as usize;
            if buffer.len() > max_len {
                buffer = &buffer[..max_len];
            }
        }

        let ino = context.ino;
        let fh = context.fh;
        let local_sync_policy = context.write_local_sync_policy;
        let in_buf = SendConstBuffer::from_slice(buffer);
        let vfs = self.vfs.clone();
        let vfs_write_started = Instant::now();
        let written = self
            .spawn_wait(async move {
                // SAFETY:
                // - `in_buf` points at WinFSP-provided request bytes that stay valid
                //   for the duration of this callback.
                // - `spawn_wait` blocks until completion, so the source memory
                //   is not accessed after this callback returns.
                // - The deferred materialization background task reads from the
                //   HandleWriterRegistry copy, NOT from `in_buf`.
                // - `u8` alignment is always valid (alignment = 1).
                let data = unsafe { in_buf.as_slice() };
                vfs.write_fh_with_deferred_materialize(
                    fh,
                    ino,
                    actual_offset,
                    data,
                    local_sync_policy,
                )
                .await
            })
            .map_err(vfs_to_winfsp_err)?;
        let vfs_write_elapsed = vfs_write_started.elapsed();

        let post_write_getattr_started = Instant::now();
        // After a successful write the dirty-attr map is always populated with an up-to-date
        // size and mtime. Peek at it directly to avoid the full ReadMetadataResolver path on
        // every write callback. Fall back to getattr only if there is no dirty state (e.g. an
        // ignored entry or a pure constrained-IO write that extended no dirty attr).
        let attr = self
            .vfs
            .peek_dirty_attr(context.ino)
            .map(Ok)
            .unwrap_or_else(|| self.vfs.getattr(context.ino))
            .map_err(vfs_to_winfsp_err)?;
        *file_info = attr_to_file_info(&attr);
        let post_write_getattr_elapsed = post_write_getattr_started.elapsed();
        self.vfs.record_winfsp_write_callback_observability(
            buffer.len(),
            local_sync_policy,
            callback_started.elapsed(),
            vfs_write_elapsed,
            post_write_getattr_elapsed,
        );

        trace!(
            ino = context.ino,
            fh = context.fh,
            offset = actual_offset,
            written,
            open_flags = context.open_flags.bits(),
            "write"
        );
        Ok(written)
    }

    fn read_directory(
        &self,
        context: &Self::FileContext,
        _pattern: Option<&U16CStr>,
        marker: DirMarker,
        buffer: &mut [u8],
    ) -> winfsp::Result<u32> {
        // On first call (no marker), populate the DirBuffer with all entries.
        trace!(target: "studiofs_winfsp::metadata_baseline::read_directory", "callback entry");
        if marker.is_none() {
            let lock = context.dir_buffer.acquire(true, None)?;
            self.populate_directory_buffer(context, &lock)?;
        }

        self.check_directory_read(context.ino)?;
        Ok(context.dir_buffer.read(marker, buffer))
    }
    fn set_delete(
        &self,
        context: &Self::FileContext,
        _file_name: &U16CStr,
        delete_file: bool,
    ) -> winfsp::Result<()> {
        self.ensure_writable()?;
        if !delete_file {
            return Ok(());
        }
        if self.vfs.is_runtime_stats_file_ino(context.ino) {
            return Err(winfsp::FspError::from(STATUS_ACCESS_DENIED));
        }
        self.vfs
            .enforce_retained_view_delete_access(context.ino)
            .map_err(vfs_to_winfsp_err)?;
        if context.is_dir {
            let healed_orphans = self.heal_directory_orphans_for_delete(context.ino)?;
            let entries = self.vfs.readdir(context.ino).map_err(vfs_to_winfsp_err)?;
            debug!(
                ino = context.ino,
                healed_orphans,
                remaining_entries = entries.len(),
                "directory delete precheck"
            );
            if !entries.is_empty() {
                return Err(winfsp::FspError::from(STATUS_DIRECTORY_NOT_EMPTY));
            }
        }
        Ok(())
    }

    fn cleanup(&self, context: &Self::FileContext, file_name: Option<&U16CStr>, flags: u32) {
        trace!(
            target: "studiofs_winfsp::metadata_baseline::cleanup",
            ino = context.ino,
            fh = context.fh,
            "callback entry"
        );
        // Current dirty-handle ordering is:
        //   write/overwrite -> optional flush -> cleanup(non-delete) -> close -> release_fh
        //
        // Non-delete `cleanup` no longer owns a foreground barrier. It is
        // still counted for observability, but dirty local state stays
        // deferred until an explicit `flush` or the mandatory last-handle
        // `close`/`release_fh` fallback drain.
        self.handle_drain().cleanup(context, file_name, flags);
    }

    fn overwrite(
        &self,
        context: &Self::FileContext,
        _file_attributes: FILE_FLAGS_AND_ATTRIBUTES,
        _replace_file_attributes: bool,
        _allocation_size: u64,
        _extra_buffer: Option<&[u8]>,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        self.ensure_writable()?;
        self.vfs.note_winfsp_overwrite_callback();
        // `Overwrite` is an immediate EOF transition, not a backgroundable
        // flush barrier. Later reads/writes in the same open sequence depend on
        // size=0 being visible before the callback returns.
        self.execute_file_size_callback(
            context,
            FileSizeCallbackAction::SetLogicalSize(0),
            file_info,
        )
    }

    fn set_basic_info(
        &self,
        context: &Self::FileContext,
        file_attributes: u32,
        creation_time: u64,
        last_access_time: u64,
        last_write_time: u64,
        _last_change_time: u64,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        self.ensure_writable()?;
        self.execute_basic_info_callback(
            context.ino,
            build_basic_info_setattr_args(
                file_attributes,
                creation_time,
                last_access_time,
                last_write_time,
            ),
            file_info,
        )
    }

    fn set_file_size(
        &self,
        context: &Self::FileContext,
        new_size: u64,
        set_allocation_size: bool,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        self.ensure_writable()?;
        // WinFSP can call this with set_allocation_size=true to reserve
        // capacity without changing logical EOF. Rust's Windows stdlib also
        // uses a zero allocation-size request as the first truncation step for
        // OpenOptions::create(true).truncate(true); honor that zero-EOF
        // transition so stale tail bytes are not exposed.
        self.execute_file_size_callback(
            context,
            resolve_file_size_callback_action(new_size, set_allocation_size),
            file_info,
        )
    }

    fn get_reparse_point_by_name(
        &self,
        file_name: &U16CStr,
        _is_directory: bool,
        buffer: &mut [u8],
    ) -> winfsp::Result<u64> {
        let attr = resolve_path(&self.vfs, file_name)?;
        if attr.kind != FileType::Symlink {
            return Err(winfsp::FspError::from(STATUS_NOT_A_REPARSE_POINT));
        }
        let target = self.vfs.readlink(attr.ino).map_err(vfs_to_winfsp_err)?;
        write_reparse_to_buffer(&target, buffer).map_err(winfsp::FspError::from)
    }

    fn get_reparse_point(
        &self,
        context: &Self::FileContext,
        _file_name: &U16CStr,
        buffer: &mut [u8],
    ) -> winfsp::Result<u64> {
        let attr = self.vfs.getattr(context.ino).map_err(vfs_to_winfsp_err)?;
        if attr.kind != FileType::Symlink {
            return Err(winfsp::FspError::from(STATUS_NOT_A_REPARSE_POINT));
        }
        let target = self.vfs.readlink(context.ino).map_err(vfs_to_winfsp_err)?;
        write_reparse_to_buffer(&target, buffer).map_err(winfsp::FspError::from)
    }

    fn set_reparse_point(
        &self,
        context: &Self::FileContext,
        _file_name: &U16CStr,
        _buffer: &[u8],
    ) -> winfsp::Result<()> {
        self.ensure_writable()?;
        self.vfs
            .reject_external_mutation(context.ino)
            .map_err(vfs_to_winfsp_err)?;
        // Symlinks are created at create() time via extra_buffer_is_reparse_point.
        Err(winfsp::FspError::from(STATUS_UNSUCCESSFUL))
    }

    fn delete_reparse_point(
        &self,
        context: &Self::FileContext,
        _file_name: &U16CStr,
        _buffer: &[u8],
    ) -> winfsp::Result<()> {
        self.ensure_writable()?;
        self.vfs
            .reject_external_mutation(context.ino)
            .map_err(vfs_to_winfsp_err)?;
        // Reparse points (symlinks) are removed via normal unlink in cleanup.
        Err(winfsp::FspError::from(STATUS_UNSUCCESSFUL))
    }

    fn rename(
        &self,
        context: &Self::FileContext,
        file_name: &U16CStr,
        new_file_name: &U16CStr,
        replace_if_exists: bool,
    ) -> winfsp::Result<()> {
        self.ensure_writable()?;
        if file_name != new_file_name {
            self.vfs
                .reject_external_mutation(context.ino)
                .map_err(vfs_to_winfsp_err)?;
        }
        tracing::debug!(
            old_path = %file_name.to_string_lossy(),
            new_path = %new_file_name.to_string_lossy(),
            replace_if_exists,
            thread_id = ?std::thread::current().id(),
            "WinFSP rename callback started"
        );
        let hidden_path = maybe_hide_platform_root_path(file_name)
            || maybe_hide_platform_root_path(new_file_name);
        if hidden_path {
            tracing::debug!(
                old_path = %file_name.to_string_lossy(),
                new_path = %new_file_name.to_string_lossy(),
                "WinFSP rename callback rejected hidden path"
            );
            return Err(winfsp::FspError::from(STATUS_OBJECT_NAME_NOT_FOUND));
        }
        let plan = self
            .resolve_rename_callback_plan(file_name, new_file_name)
            .map_err(|error| {
                tracing::debug!(
                    old_path = %file_name.to_string_lossy(),
                    new_path = %new_file_name.to_string_lossy(),
                    error = %error,
                    "WinFSP rename callback parent resolution failed"
                );
                error
            })?;

        if let Err(err) = self.vfs.rename(
            plan.old_parent,
            &plan.old_name,
            plan.new_parent,
            &plan.new_name,
            replace_if_exists,
        ) {
            tracing::warn!(
                old_path = %file_name.to_string_lossy(),
                new_path = %new_file_name.to_string_lossy(),
                old_parent = plan.old_parent,
                old_name = %String::from_utf8_lossy(&plan.old_name),
                new_parent = plan.new_parent,
                new_name = %String::from_utf8_lossy(&plan.new_name),
                error = %err,
                "WinFSP rename callback VFS rename failed"
            );
            return Err(vfs_to_winfsp_err(err));
        }

        Ok(())
    }

    fn flush(
        &self,
        context: Option<&Self::FileContext>,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        if let Some(ctx) = context {
            self.run_flush_callback(ctx.ino, ctx.fh)
                .map_err(vfs_to_winfsp_err)?;

            let attr = match self.vfs.peek_dirty_attr(ctx.ino) {
                Some(attr) => attr,
                None => match self.vfs.getattr(ctx.ino) {
                    Ok(attr) => attr,
                    Err(error @ VfsError::Meta(MetaError::InodeNotFound(_))) => self
                        .vfs
                        .get_open_file_attr(ctx.fh)
                        .ok_or(error)
                        .map_err(vfs_to_winfsp_err)?,
                    Err(error) => return Err(vfs_to_winfsp_err(error)),
                },
            };
            *file_info = attr_to_file_info(&attr);
            debug!(ino = ctx.ino, "flush");
        } else {
            self.vfs.note_winfsp_flush_callback();
        }
        Ok(())
    }

    fn get_volume_info(&self, out_volume_info: &mut VolumeInfo) -> winfsp::Result<()> {
        let capacity = self.vfs.capacity_bytes().map_err(vfs_to_winfsp_err)?;
        out_volume_info.total_size = capacity.total_bytes;
        out_volume_info.free_size = capacity.free_bytes;

        out_volume_info.set_volume_label(&self.volume_label);
        Ok(())
    }
}

impl AsyncFileSystemContext for StudioFsContext {
    fn read_async(
        &self,
        context: &Self::FileContext,
        buffer: &mut [u8],
        offset: u64,
    ) -> impl std::future::Future<Output = winfsp::Result<u32>> + Send {
        let callback_start = Instant::now();
        // The mount dispatches reads only here (`new_with_timer_async`), so the
        // synthetic runtime stats file must be served from this callback.
        let runtime_stats_read = self.vfs.is_runtime_stats_file_ino(context.ino).then(|| {
            match context.runtime_stats_snapshot.as_deref() {
                // The reported size exceeds the snapshot; a zero-byte success inside it can
                // make an on-access reader retry forever and hold every open in the kernel.
                Some(bytes) if offset >= bytes.len() as u64 => {
                    Err(winfsp::FspError::from(STATUS_END_OF_FILE))
                }
                Some(bytes) => Ok(studiofs_vfs::read_runtime_stats_buffer(
                    bytes, offset, buffer,
                )),
                None => Err(winfsp::FspError::from(STATUS_INVALID_PARAMETER)),
            }
        });
        let ino = context.ino;
        let fh = context.fh;
        let open_flags = context.open_flags;
        let disable_os_cache = context.disable_os_cache;
        let vfs = self.vfs.clone();
        let async_callback_tracker = self.async_callback_tracker.clone();

        async move {
            if let Some(result) = runtime_stats_read {
                return result;
            }
            let admission = async_callback_tracker.try_enter();
            vfs.record_winfsp_read_admission(callback_start.elapsed(), admission.is_ok());
            let _callback = admission?;
            let read = vfs.read_into_fh(fh, ino, offset, buffer).await;
            let completed = Instant::now();
            let result = match read {
                Ok(n) => {
                    vfs.record_winfsp_read_callback_observability(n, callback_start.elapsed());
                    context.record_read_callback(n);
                    if !disable_os_cache {
                        vfs.note_winfsp_os_cache_miss_read(n);
                    }
                    trace!(ino, fh, offset, n, open_flags = open_flags.bits(), "read");
                    Ok(n)
                }
                Err(e) => {
                    debug!(ino, fh, offset, requested = buffer.len(), error = %e, "WinFSP read failed");
                    Err(vfs_to_winfsp_err(e))
                }
            };
            vfs.record_winfsp_read_return(
                completed.elapsed(),
                callback_start.elapsed(),
                result.as_ref().ok().copied(),
            );
            result
        }
    }

    fn write_async(
        &self,
        context: &Self::FileContext,
        mut buffer: &[u8],
        offset: u64,
        write_to_eof: bool,
        constrained_io: bool,
        file_info: &mut FileInfo,
    ) -> impl std::future::Future<Output = winfsp::Result<u32>> + Send {
        trace!(
            target: "studiofs_winfsp::metadata_baseline::write",
            ino = context.ino,
            fh = context.fh,
            offset,
            len = buffer.len(),
            constrained_io,
            "callback entry"
        );
        let callback_started = Instant::now();
        let ino = context.ino;
        let fh = context.fh;
        let open_flags = context.open_flags;
        let local_sync_policy = context.write_local_sync_policy;
        let read_only = self.read_only;
        let vfs = self.vfs.clone();
        let async_callback_tracker = self.async_callback_tracker.clone();

        async move {
            let _callback = async_callback_tracker.try_enter()?;
            if read_only {
                return Err(winfsp::FspError::from(STATUS_ACCESS_DENIED));
            }
            vfs.reject_external_mutation(ino)
                .map_err(vfs_to_winfsp_err)?;
            vfs.note_winfsp_write_callback();
            let pre_write_size =
                pre_write_size_for_winfsp_write(&vfs, ino, write_to_eof, constrained_io)?;
            let actual_offset = if write_to_eof {
                pre_write_size.unwrap_or(offset)
            } else {
                offset
            };

            if constrained_io && let Some(fsize) = pre_write_size {
                if actual_offset >= fsize {
                    return Ok(0);
                }
                let max_len = (fsize - actual_offset) as usize;
                if buffer.len() > max_len {
                    buffer = &buffer[..max_len];
                }
            }

            let vfs_write_started = Instant::now();
            let written = vfs
                .write_fh_with_deferred_materialize(
                    fh,
                    ino,
                    actual_offset,
                    buffer,
                    local_sync_policy,
                )
                .await
                .map_err(vfs_to_winfsp_err)?;
            let vfs_write_elapsed = vfs_write_started.elapsed();

            let post_write_getattr_started = Instant::now();
            let attr = vfs
                .peek_dirty_attr(ino)
                .map(Ok)
                .unwrap_or_else(|| vfs.getattr(ino))
                .map_err(vfs_to_winfsp_err)?;
            *file_info = attr_to_file_info(&attr);
            let post_write_getattr_elapsed = post_write_getattr_started.elapsed();
            vfs.record_winfsp_write_callback_observability(
                buffer.len(),
                local_sync_policy,
                callback_started.elapsed(),
                vfs_write_elapsed,
                post_write_getattr_elapsed,
            );

            trace!(
                ino,
                fh,
                offset = actual_offset,
                written,
                open_flags = open_flags.bits(),
                "write"
            );
            Ok(written)
        }
    }

    async fn read_directory_async(
        &self,
        context: &Self::FileContext,
        pattern: Option<&U16CStr>,
        marker: DirMarker<'_>,
        buffer: &mut [u8],
    ) -> winfsp::Result<u32> {
        trace!(target: "studiofs_winfsp::metadata_baseline::read_directory", "callback entry");
        let _callback = self.async_callback_tracker.try_enter()?;
        let _ = pattern;
        if marker.is_none() {
            self.populate_directory_async(context).await?;
        }
        self.check_directory_read(context.ino)?;
        Ok(context.dir_buffer.read(marker, buffer))
    }

    fn spawn_task(&self, future: impl std::future::Future<Output = ()> + Send + 'static) {
        // Admit before queueing so a future that has not been polled yet is
        // still included in the shutdown drain.
        let callback = self.async_callback_tracker.enter_task();
        self.rt.spawn(async move {
            let _callback = callback;
            future.await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::is_benign_cleanup_delete_error;
    use super::{
        CREATE_DISPOSITION_SHIFT, CreateCallbackKind, FILE_ACTION_MODIFIED, FILE_ACTION_REMOVED,
        FILE_APPEND_DATA_ACCESS, FILE_CREATE_DISPOSITION, FILE_DIRECTORY_FILE_OPTION,
        FILE_FLAG_NO_BUFFERING_ATTRIBUTE, FILE_FLAG_WRITE_THROUGH_ATTRIBUTE,
        FILE_GENERIC_READ_ACCESS, FILE_GENERIC_WRITE_ACCESS,
        FILE_NO_INTERMEDIATE_BUFFERING_CREATE_OPTION, FILE_NOTIFY_CHANGE_ATTRIBUTES,
        FILE_NOTIFY_CHANGE_DIR_NAME, FILE_NOTIFY_CHANGE_FILE_NAME, FILE_NOTIFY_CHANGE_LAST_WRITE,
        FILE_NOTIFY_CHANGE_SIZE, FILE_OVERWRITE_IF_DISPOSITION, FILE_READ_ATTRIBUTES_ACCESS,
        FILE_READ_DATA_ACCESS, FILE_WRITE_ATTRIBUTES_ACCESS, FILE_WRITE_DATA_ACCESS,
        FILE_WRITE_THROUGH_CREATE_OPTION, FileSizeCallbackAction, PATH_STACK_BUFFER_BYTES,
        PreparedWinfspNotifications, READ_CONTROL_ACCESS, STATUS_ACCESS_DENIED,
        STATUS_BAD_NETWORK_PATH, STATUS_BUFFER_TOO_SMALL, STATUS_DATA_ERROR,
        STATUS_DIRECTORY_NOT_EMPTY, STATUS_DISK_CORRUPT_ERROR, STATUS_DISK_FULL,
        STATUS_EA_TOO_LARGE, STATUS_END_OF_FILE, STATUS_INVALID_PARAMETER, STATUS_IO_DEVICE_ERROR,
        STATUS_IO_TIMEOUT, STATUS_OBJECT_NAME_COLLISION, STATUS_OBJECT_NAME_INVALID,
        STATUS_OBJECT_NAME_NOT_FOUND, SYNCHRONIZE_ACCESS, StudioFileHandle, StudioFsContext,
        WinfspAsyncCallbackTracker, WinfspInvalidationQueue, WinfspKernelInvalidator,
        WinfspMetadataCachePolicy, attr_to_file_info, build_basic_info_setattr_args,
        build_notify_info, encode_symlink_reparse, hidden_platform_root_path_component,
        ino_to_windows_path, is_runtime_stats_windows_path, maybe_hide_platform_root_entry,
        maybe_hide_platform_root_path, notify_filter_for_kind, open_flags_from_access,
        resolve_create_callback_kind, resolve_file_size_callback_action,
        should_disable_winfsp_file_cache, should_truncate_existing_file_on_open,
        unix_nanos_to_filetime, vfs_to_winfsp_err, winfsp_regular_file_allocation_size,
        with_lossy_utf16_path, write_local_sync_policy_from_create_options,
        write_local_sync_policy_from_create_parameters,
    };
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::sync::Barrier;
    use std::time::Duration;
    use studiofs_data::store::DataStoreConfig;
    use studiofs_meta::{
        CURRENT_FORMAT_VERSION, DirEntryValue, FileType, FormatInfo, Ino, InodeAttr, MetaFormat,
        MetadataConfig, ROOT_INO, RedbMetaEngine, SetattrArgs, TimeSpec,
    };
    use studiofs_meta::{FileLockLease, HardLockKind, MetaError};
    use studiofs_vfs::{
        DirectoryEnumerationObservation, KernelInvalidator, LocalSyncPolicy, OpenFlags,
        ReadAheadOwner, StudioVfs, VfsConfig,
    };
    use studiofs_vfs::{RUNTIME_STATS_FILE_INO, RUNTIME_STATS_FILE_REPORTED_SIZE, VfsError};
    use tempfile::TempDir;
    use tokio::runtime::Runtime;
    use winfsp::U16CString;
    use winfsp::filesystem::{AsyncFileSystemContext, FileSystemContext, VolumeInfo};
    use winfsp::notify::NotifyingFileSystemContext;

    fn rename_case(
        context: &StudioFsContext,
        ino: Ino,
        old_path: &str,
        new_path: &str,
        replace: bool,
    ) -> winfsp::Result<()> {
        let handle = StudioFileHandle::new(ino, false, 0, OpenFlags::RDONLY);
        let old_path = U16CString::from_str(old_path).expect("old path");
        let new_path = U16CString::from_str(new_path).expect("new path");
        context.rename(&handle, old_path.as_ucstr(), new_path.as_ucstr(), replace)
    }

    fn cache_observation(
        namespace_epoch: u64,
        directory_generation: u64,
    ) -> DirectoryEnumerationObservation {
        DirectoryEnumerationObservation {
            namespace_epoch,
            directory_generation,
            attribute_generation: 0,
            acl_epoch: 0,
            acl_namespace_epoch: 0,
            access_level: 2,
        }
    }

    #[test]
    fn unreturned_release_counts_until_task_drops() {
        let (_tmp, _vfs, mut ctx, _queue) = make_test_context("release-tracking");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        ctx.rt = runtime.handle().clone();
        let tracker = ctx.async_callback_tracker();
        tracker.close();
        ctx.release_unreturned_handle(&StudioFileHandle::new(42, false, 7, OpenFlags::RDONLY));
        assert!(!tracker.wait_for_quiescence(Duration::ZERO));
        drop(runtime);
        assert!(tracker.wait_for_quiescence(Duration::from_secs(1)));
    }

    #[test]
    fn async_callback_tracker_drains_admitted_work_before_rejecting_new_work() {
        let tracker = Arc::new(WinfspAsyncCallbackTracker::new());
        let guard = tracker.try_enter().expect("tracker should admit work");

        assert_eq!(tracker.in_flight(), 1);
        assert!(
            !tracker.wait_for_quiescence(Duration::from_millis(1)),
            "quiescence must wait for admitted async work"
        );

        tracker.close();
        assert!(
            tracker.try_enter().is_err(),
            "closed tracker must reject new async work"
        );
        assert_eq!(tracker.in_flight(), 1, "rejected entry must not count");

        drop(guard);
        assert!(tracker.wait_for_quiescence(Duration::from_secs(1)));
        assert_eq!(tracker.in_flight(), 0);
    }

    #[test]
    fn callback_buffer_helpers_live_in_focused_module_and_remain_send() {
        fn assert_send<T: Send>() {}

        assert_send::<super::buffers::SendConstBuffer>();
    }

    #[test]
    fn callback_plan_helpers_live_in_focused_module() {
        assert!(std::mem::size_of::<super::plans::CreateCallbackPlan>() > 0);
        assert!(std::mem::size_of::<super::plans::RenameCallbackPlan>() > 0);
    }

    #[test]
    fn callback_invalidation_helper_lives_in_focused_module() {
        assert!(std::mem::size_of::<super::invalidation::WinfspKernelInvalidator>() > 0);
    }

    fn test_format_info(volume_suffix: &str) -> FormatInfo {
        let volume_name = format!("winfsp-test-{volume_suffix}-{}", std::process::id());
        FormatInfo {
            format_version: CURRENT_FORMAT_VERSION,
            name: volume_name.clone(),
            uuid: format!("winfsp-test-uuid-{volume_suffix}"),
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

    pub(super) fn make_test_vfs(
        tmp: &TempDir,
        volume_suffix: &str,
        rt: &Runtime,
    ) -> Arc<StudioVfs> {
        let db_path = tmp.path().join("meta.redb");
        let meta = Arc::new(RedbMetaEngine::open(&db_path).expect("open RedbMetaEngine"));
        meta.init_root(0, 0).expect("init root");

        let format_info = test_format_info(volume_suffix);
        meta.set_format_info(&format_info).expect("set format info");
        let data_config = DataStoreConfig::from(&format_info);

        let cache_dir = tmp.path().join("cache");
        let _guard = rt.enter();
        let vfs = StudioVfs::new(
            meta,
            &data_config,
            cache_dir.to_str().expect("cache dir str"),
            64 * 1024 * 1024,
            32 * 1024 * 1024,
            VfsConfig::default()
                .try_into()
                .expect("default VFS config should validate"),
        )
        .expect("create vfs");
        vfs.start().expect("start vfs background workers");
        vfs
    }

    pub(super) fn make_test_context(
        volume_suffix: &str,
    ) -> (
        TempDir,
        Arc<StudioVfs>,
        StudioFsContext,
        Arc<WinfspInvalidationQueue>,
    ) {
        make_test_context_with_cache_policy(volume_suffix, WinfspMetadataCachePolicy::default())
    }

    pub(super) fn make_test_context_with_cache_policy(
        volume_suffix: &str,
        metadata_cache_policy: WinfspMetadataCachePolicy,
    ) -> (
        TempDir,
        Arc<StudioVfs>,
        StudioFsContext,
        Arc<WinfspInvalidationQueue>,
    ) {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let rt = Arc::new(Runtime::new().expect("runtime"));
        let vfs = make_test_vfs(&tmp, volume_suffix, &rt);
        let queue = WinfspInvalidationQueue::new(&vfs);
        let ctx = StudioFsContext::new_for_tests_with_cache_policy(
            vfs.clone(),
            rt,
            queue.clone(),
            false,
            metadata_cache_policy,
        );
        (tmp, vfs, ctx, queue)
    }

    #[test]
    fn get_volume_info_uses_cached_volume_label() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("cached-volume-label");
        let expected_label = vfs.volume_name().expect("volume name should be available");
        assert_eq!(ctx.volume_label, expected_label);
        // SAFETY: FSP_FSCTL_VOLUME_INFO contains only integer fields and arrays, so zero is valid.
        let mut raw_volume_info =
            unsafe { std::mem::zeroed::<winfsp_sys::FSP_FSCTL_VOLUME_INFO>() };
        let mut expected_volume_label = vec![0; raw_volume_info.VolumeLabel.len()];
        for (unit, expected) in expected_volume_label
            .iter_mut()
            .zip(expected_label.encode_utf16())
        {
            *unit = expected;
        }

        // SAFETY: winfsp 0.13.2's repr(C) VolumeInfo contains only integer fields and arrays;
        // every bit pattern is valid for those fields, so a zeroed value is initialized.
        let mut volume_info = unsafe { std::mem::zeroed::<VolumeInfo>() };
        ctx.get_volume_info(&mut volume_info)
            .expect("volume info should be available");

        let label_offset = std::mem::offset_of!(winfsp_sys::FSP_FSCTL_VOLUME_INFO, VolumeLabel);
        // SAFETY: winfsp 0.13.2 defines VolumeInfo as repr(C) with fields matching
        // FSP_FSCTL_VOLUME_INFO in order and type, and asserts equal size/alignment. The label
        // array starts at the FFI type's VolumeLabel offset. It is initialized by zeroed above
        // and set_volume_label writes its prefix. The FFI field length bounds the copy, which
        // reads only the label field and avoids struct padding.
        unsafe {
            std::ptr::copy_nonoverlapping(
                std::ptr::addr_of!(volume_info)
                    .cast::<u8>()
                    .add(label_offset)
                    .cast::<u16>(),
                raw_volume_info.VolumeLabel.as_mut_ptr(),
                raw_volume_info.VolumeLabel.len(),
            );
        }
        assert_eq!(
            raw_volume_info.VolumeLabel.as_slice(),
            expected_volume_label.as_slice()
        );
    }

    #[test]
    fn rename_callback_moves_file_to_new_path() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("rename-callback");
        let file = vfs
            .create(ROOT_INO, b"old", 0, 0, 0o644)
            .expect("create file");
        // The callback resolves paths itself; the handle's access flags are not consulted.
        let handle = StudioFileHandle::new(file.ino, false, 0, OpenFlags::RDONLY);
        let old_path = U16CString::from_str(r"\old").expect("old path");
        let new_path = U16CString::from_str(r"\new").expect("new path");

        ctx.rename(&handle, old_path.as_ucstr(), new_path.as_ucstr(), false)
            .expect("rename callback should move the file");
        assert_eq!(
            vfs.lookup(ROOT_INO, b"new").expect("renamed file").ino,
            file.ino
        );
        assert!(vfs.lookup(ROOT_INO, b"old").is_err());
    }

    #[test]
    fn rename_without_replace_rejects_existing_file_and_directory() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("rename-collision");
        let source_file = vfs.create(ROOT_INO, b"source-file", 0, 0, 0o644).unwrap();
        let target_file = vfs.create(ROOT_INO, b"target-file", 0, 0, 0o644).unwrap();
        let source_dir = vfs.mkdir(ROOT_INO, b"source-dir", 0, 0, 0o755).unwrap();
        let target_dir = vfs.mkdir(ROOT_INO, b"target-dir", 0, 0, 0o755).unwrap();

        for (source, target, old, new) in [
            (
                source_file.ino,
                target_file.ino,
                r"\source-file",
                r"\target-file",
            ),
            (
                source_dir.ino,
                target_dir.ino,
                r"\source-dir",
                r"\target-dir",
            ),
        ] {
            let error = rename_case(&ctx, source, old, new, false)
                .expect_err("no-replace rename must reject an existing target");
            assert_eq!(error.to_ntstatus(), STATUS_OBJECT_NAME_COLLISION.0);
            assert_eq!(
                vfs.lookup(ROOT_INO, &old.as_bytes()[1..]).unwrap().ino,
                source
            );
            assert_eq!(
                vfs.lookup(ROOT_INO, &new.as_bytes()[1..]).unwrap().ino,
                target
            );
        }
    }

    #[test]
    fn rename_with_replace_keeps_nonempty_directory_target_unchanged() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("rename-nonempty-dir");
        let source = vfs.mkdir(ROOT_INO, b"source", 0, 0, 0o755).unwrap();
        let target = vfs.mkdir(ROOT_INO, b"target", 0, 0, 0o755).unwrap();
        let child = vfs.create(target.ino, b"child", 0, 0, 0o644).unwrap();

        let error = rename_case(&ctx, source.ino, r"\source", r"\target", true)
            .expect_err("nonempty directory target must remain non-replaceable");

        assert_eq!(error.to_ntstatus(), STATUS_DIRECTORY_NOT_EMPTY.0);
        assert_eq!(vfs.lookup(ROOT_INO, b"source").unwrap().ino, source.ino);
        assert_eq!(vfs.lookup(ROOT_INO, b"target").unwrap().ino, target.ino);
        assert_eq!(vfs.lookup(target.ino, b"child").unwrap().ino, child.ino);
    }

    #[test]
    fn rename_callback_rejects_missing_source_without_changing_target() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("rename-missing-source");
        let target = vfs
            .create(ROOT_INO, b"target", 0, 0, 0o644)
            .expect("create target");
        let handle = StudioFileHandle::new(target.ino, false, 0, OpenFlags::RDONLY);
        let missing_path = U16CString::from_str(r"\missing").expect("missing path");
        let target_path = U16CString::from_str(r"\target").expect("target path");
        let error = ctx
            .rename(
                &handle,
                missing_path.as_ucstr(),
                target_path.as_ucstr(),
                false,
            )
            .expect_err("missing source should fail");
        assert_eq!(error.to_ntstatus(), STATUS_OBJECT_NAME_NOT_FOUND.0);
        assert_eq!(
            vfs.lookup(ROOT_INO, b"target").expect("target remains").ino,
            target.ino
        );
    }

    #[test]
    fn rename_callback_rejects_hidden_source_and_target_paths() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("rename-hidden-path");
        let file = vfs
            .create(ROOT_INO, b"visible", 0, 0, 0o644)
            .expect("create visible file");
        let handle = StudioFileHandle::new(file.ino, false, 0, OpenFlags::RDONLY);
        let visible_path = U16CString::from_str(r"\visible").expect("visible path");
        let other_path = U16CString::from_str(r"\other").expect("other path");
        let hidden_path = U16CString::from_str(r"\.Trashes\501").expect("hidden path");
        let hidden_source_path = U16CString::from_str(r"\.Trashes\source").expect("hidden path");

        for (old_path, new_path) in [
            (visible_path.as_ucstr(), hidden_path.as_ucstr()),
            (hidden_source_path.as_ucstr(), other_path.as_ucstr()),
        ] {
            let error = ctx
                .rename(&handle, old_path, new_path, false)
                .expect_err("hidden platform path should not be renamed");
            assert_eq!(error.to_ntstatus(), STATUS_OBJECT_NAME_NOT_FOUND.0);
        }

        assert_eq!(
            vfs.lookup(ROOT_INO, b"visible")
                .expect("source remains")
                .ino,
            file.ino
        );
        assert!(vfs.lookup(ROOT_INO, b"other").is_err());
    }

    #[test]
    fn rename_callback_rejects_read_only_context() {
        let (_tmp, vfs, ctx, queue) = make_test_context("rename-read-only");
        let file = vfs
            .create(ROOT_INO, b"source", 0, 0, 0o644)
            .expect("create source");
        let runtime = ctx
            ._test_runtime
            .as_ref()
            .expect("test context retains its runtime")
            .clone();
        let read_only_ctx = StudioFsContext::new_for_tests(vfs.clone(), runtime, queue, true);
        let handle = StudioFileHandle::new(file.ino, false, 0, OpenFlags::RDONLY);
        let old_path = U16CString::from_str(r"\source").expect("source path");
        let new_path = U16CString::from_str(r"\target").expect("target path");

        let error = read_only_ctx
            .rename(&handle, old_path.as_ucstr(), new_path.as_ucstr(), false)
            .expect_err("read-only context should reject rename");
        assert_eq!(error.to_ntstatus(), STATUS_ACCESS_DENIED.0);
        assert_eq!(
            vfs.lookup(ROOT_INO, b"source").expect("source remains").ino,
            file.ino
        );
        assert!(vfs.lookup(ROOT_INO, b"target").is_err());
    }

    pub(super) fn flush_barrier_calls(vfs: &StudioVfs) -> u64 {
        vfs.write_path_observability_snapshot().flush_barrier_calls
    }

    fn sync_data_calls(vfs: &StudioVfs) -> u64 {
        vfs.write_path_observability_snapshot()
            .payload_store_sync_data
            .calls
    }

    pub(super) fn wait_until(
        timeout: std::time::Duration,
        mut condition: impl FnMut() -> bool,
    ) -> bool {
        let started = std::time::Instant::now();
        while started.elapsed() < timeout {
            if condition() {
                return true;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        condition()
    }

    pub(super) fn winfsp_callbacks(
        vfs: &StudioVfs,
    ) -> studiofs_vfs::VfsWritePathWinfspCallbackStats {
        vfs.write_path_observability_snapshot().winfsp_callbacks
    }

    pub(super) fn winfsp_foreground_flushes(
        vfs: &StudioVfs,
    ) -> studiofs_vfs::VfsWritePathWinfspForegroundFlushStats {
        vfs.write_path_observability_snapshot()
            .winfsp_foreground_flushes
    }

    #[test]
    fn studiofs_context_implements_async_winfsp_io_surface() {
        fn assert_async_context<T>()
        where
            T: AsyncFileSystemContext,
            <T as FileSystemContext>::FileContext: Sync,
        {
        }

        assert_async_context::<StudioFsContext>();
    }

    #[test]
    fn cleanup_delete_not_found_is_benign() {
        let err = VfsError::Meta(MetaError::EntryNotFound {
            parent: 1,
            name: "gone".into(),
        });
        assert!(is_benign_cleanup_delete_error(&err, false));
        assert!(is_benign_cleanup_delete_error(&err, true));
    }

    #[test]
    fn granted_access_maps_to_expected_open_flags() {
        let readonly = open_flags_from_access(FILE_READ_DATA_ACCESS, 0);
        assert_eq!(readonly.bits(), OpenFlags::RDONLY.bits());

        let writeonly = open_flags_from_access(FILE_WRITE_DATA_ACCESS, 0);
        assert_eq!(writeonly.bits(), OpenFlags::WRONLY.bits());

        let append = open_flags_from_access(FILE_APPEND_DATA_ACCESS, 0);
        assert_eq!(append.bits(), OpenFlags::WRONLY.bits());

        let readwrite =
            open_flags_from_access(FILE_GENERIC_READ_ACCESS | FILE_GENERIC_WRITE_ACCESS, 0);
        assert_eq!(readwrite.bits(), OpenFlags::RDWR.bits());

        let unbuffered = open_flags_from_access(
            FILE_READ_DATA_ACCESS,
            FILE_NO_INTERMEDIATE_BUFFERING_CREATE_OPTION | FILE_WRITE_THROUGH_CREATE_OPTION,
        );
        assert_eq!(unbuffered.bits(), OpenFlags::RDONLY.bits());
    }

    #[test]
    fn read_handles_with_metadata_access_keep_winfsp_file_cache() {
        let read_metadata_access = FILE_READ_DATA_ACCESS
            | FILE_READ_ATTRIBUTES_ACCESS
            | FILE_WRITE_ATTRIBUTES_ACCESS
            | READ_CONTROL_ACCESS
            | SYNCHRONIZE_ACCESS;

        let flags = open_flags_from_access(read_metadata_access, 0);

        assert_eq!(flags.bits(), OpenFlags::RDONLY.bits());
        assert!(!should_disable_winfsp_file_cache(false, flags, false, 0, 0));
    }

    #[test]
    fn handle_read_callback_snapshot_tracks_callbacks_and_bytes() {
        let handle = StudioFileHandle::new(42, false, 7, OpenFlags::RDONLY);

        assert_eq!(handle.read_callback_snapshot(), (0, 0));

        handle.record_read_callback(128);
        handle.record_read_callback(256);

        assert_eq!(handle.read_callback_snapshot(), (2, 384));
    }

    #[test]
    fn directory_snapshot_cache_reuses_entries_and_enforces_budgets() {
        let cache = super::directory_cache::DirectorySnapshotCache::new(1, 128);
        let key = super::directory_cache::DirectorySnapshotCacheKey::for_test(11);
        let observation = cache_observation(1, 0);
        let snapshot = super::directory_cache::DirectorySnapshot::empty_for_test(64);

        assert!(cache.insert(key, observation, snapshot));
        assert!(cache.lookup(&key, observation).is_some());

        let stats = cache.snapshot();
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.misses, 0);
        assert_eq!(stats.evictions, 0);
        assert_eq!(stats.invalidations, 0);
        assert_eq!(stats.occupancy_entries, 1);
        assert_eq!(stats.occupancy_bytes, 64);
        assert_eq!(stats.entry_budget, 1);
        assert_eq!(stats.byte_budget, 128);

        let replacement_key = super::directory_cache::DirectorySnapshotCacheKey::for_test(12);
        assert!(cache.insert(
            replacement_key,
            observation,
            super::directory_cache::DirectorySnapshot::empty_for_test(64),
        ));
        let stats = cache.snapshot();
        assert_eq!(stats.evictions, 1);
        assert_eq!(stats.occupancy_entries, 1);
        assert_eq!(stats.occupancy_bytes, 64);
    }

    #[test]
    fn directory_snapshot_cache_rejects_stale_observations_and_resets_by_namespace_epoch() {
        let cache = super::directory_cache::DirectorySnapshotCache::new(4, 256);
        let key = super::directory_cache::DirectorySnapshotCacheKey::for_test(11);
        let first_observation = cache_observation(1, 0);
        let changed_observation = cache_observation(1, 1);
        let reset_observation = cache_observation(2, 1);

        assert!(cache.insert(
            key,
            first_observation,
            super::directory_cache::DirectorySnapshot::empty_for_test(64),
        ));
        assert!(cache.lookup(&key, changed_observation).is_none());
        assert!(cache.insert(
            key,
            changed_observation,
            super::directory_cache::DirectorySnapshot::empty_for_test(64),
        ));
        assert!(cache.lookup(&key, reset_observation).is_none());

        let stats = cache.snapshot();
        assert_eq!(stats.misses, 2);
        assert!(stats.invalidations >= 2);
        assert_eq!(stats.occupancy_entries, 0);
        assert_eq!(stats.occupancy_bytes, 0);
    }

    #[test]
    fn directory_snapshot_cache_rejects_oversized_entries() {
        let cache = super::directory_cache::DirectorySnapshotCache::new(4, 64);
        let key = super::directory_cache::DirectorySnapshotCacheKey::for_test(11);
        let observation = cache_observation(1, 0);

        assert!(!cache.insert(
            key,
            observation,
            super::directory_cache::DirectorySnapshot::empty_for_test(65),
        ));

        let stats = cache.snapshot();
        assert_eq!(stats.occupancy_entries, 0);
        assert_eq!(stats.occupancy_bytes, 0);
    }

    #[test]
    fn snapshot_placeholder_metadata_open_and_enumeration() {
        let fixture =
            studiofs_vfs::contract_harness::ContractVfsFixture::new("win-snapshot").unwrap();
        let expired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let vfs = fixture.snapshot_for_bridge(expired.clone()).unwrap();
        let queue = WinfspInvalidationQueue::new(&vfs);
        let ctx =
            StudioFsContext::new_for_tests(vfs, Arc::new(Runtime::new().unwrap()), queue, true);
        let name = U16CString::from_str(r"\offline").unwrap();
        let open = |access| {
            FileSystemContext::open(
                &ctx,
                name.as_ucstr(),
                0,
                access,
                &mut empty_open_file_info(),
            )
        };
        let handle = open(FILE_READ_ATTRIBUTES_ACCESS).unwrap();
        assert!(handle.is_dir);
        assert_eq!(
            open(FILE_READ_DATA_ACCESS).err().unwrap().to_ntstatus(),
            STATUS_BAD_NETWORK_PATH.0
        );
        assert_eq!(
            ctx.check_directory_read(handle.ino)
                .unwrap_err()
                .to_ntstatus(),
            STATUS_BAD_NETWORK_PATH.0
        );
        ctx.check_directory_read(ROOT_INO).unwrap();
        expired.store(true, std::sync::atomic::Ordering::Release);
        assert_eq!(
            ctx.check_directory_read(ROOT_INO)
                .unwrap_err()
                .to_ntstatus(),
            STATUS_ACCESS_DENIED.0
        );
    }

    #[test]
    fn directory_snapshot_waits_for_capacity_before_scheduling_blocking_work() {
        let (_tmp, _vfs, ctx, _queue) = make_test_context("bounded-directory");
        let handle = StudioFileHandle::new(ROOT_INO, true, 0, OpenFlags::RDONLY);
        ctx.rt.block_on(async {
            let capacity = ctx.directory_slots.available_permits();
            let held = ctx
                .directory_slots
                .try_acquire_many(capacity as u32)
                .unwrap();
            let mut read = Box::pin(ctx.populate_directory_async(&handle));
            assert!(futures::poll!(&mut read).is_pending());
            assert_eq!(ctx.async_callback_tracker.in_flight(), 0);
            drop(held);
            tokio::time::timeout(Duration::from_secs(5), read)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(ctx.directory_slots.available_permits(), capacity);
        });
    }

    #[test]
    fn directory_snapshot_async_population_reuses_the_snapshot_and_releases_tracker() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("async-directory-snapshot");
        vfs.create(ROOT_INO, b"async.txt", 0, 0, 0o644).unwrap();
        let handle = StudioFileHandle::new(ROOT_INO, true, 0, OpenFlags::RDONLY);
        for _ in 0..2 {
            ctx.rt
                .block_on(ctx.populate_directory_async(&handle))
                .unwrap();
        }
        assert_eq!(ctx.directory_snapshot_cache.snapshot().hits, 1);
        assert!(
            ctx.async_callback_tracker
                .wait_for_quiescence(std::time::Duration::from_secs(1))
        );
    }

    #[test]
    fn directory_snapshot_stores_compact_entries_for_short_names() {
        let (_tmp, vfs, mut ctx, _queue) = make_test_context("compact-directory-snapshot");
        let long_name = "a-longer-child-name.txt";
        let short_name = "b.txt";
        vfs.create(ROOT_INO, long_name.as_bytes(), 1000, 1000, 0o644)
            .expect("create long-named child");
        vfs.create(ROOT_INO, short_name.as_bytes(), 1000, 1000, 0o644)
            .expect("create short-named child");
        let entry_size = std::mem::size_of::<super::CachedDirInfo>();
        let child_size = std::mem::size_of::<super::directory_cache::DirectorySnapshotChild>();
        let name_units = long_name.encode_utf16().count() + short_name.encode_utf16().count();
        let expected_bytes = 2 * entry_size + 2 * child_size + name_units * 2;
        ctx.directory_snapshot_cache = Arc::new(
            super::directory_cache::DirectorySnapshotCache::new(1, expected_bytes),
        );
        let handle = StudioFileHandle::new(ROOT_INO, true, 0, OpenFlags::RDONLY);
        let lock = handle
            .dir_buffer
            .acquire(true, None)
            .expect("acquire directory buffer");

        ctx.populate_directory_buffer(&handle, &lock)
            .expect("populate directory buffer");

        let stats = ctx.directory_snapshot_cache.snapshot();
        assert_eq!(stats.occupancy_entries, 1);
        assert_eq!(stats.occupancy_bytes, expected_bytes);
    }

    #[test]
    fn oversized_directory_snapshot_falls_back_to_direct_buffer_population() {
        let (_tmp, vfs, mut ctx, _queue) = make_test_context("oversized-directory-snapshot");
        let expected_names = ["a-001.txt", "b-002.txt", "c-003.txt"];
        for name in expected_names {
            vfs.create(ROOT_INO, name.as_bytes(), 1000, 1000, 0o644)
                .expect("create child");
        }
        let entries = vfs
            .readdir_with_attrs(ROOT_INO)
            .expect("read children to verify fallback setup");
        let mut actual_names: Vec<_> = entries
            .iter()
            .map(|entry| entry.entry.name.as_slice())
            .collect();
        actual_names.sort_unstable();
        let mut expected_names = expected_names.map(str::as_bytes);
        expected_names.sort_unstable();
        assert_eq!(actual_names, expected_names);

        let fixed_byte_size = std::mem::size_of::<super::CachedDirInfo>() * 2;
        let child_name_units = expected_names[0].len();
        assert!(
            expected_names
                .iter()
                .all(|name| name.len() == child_name_units)
        );
        let one_child_bytes = std::mem::size_of::<super::directory_cache::DirectorySnapshotChild>()
            + child_name_units * std::mem::size_of::<u16>();
        let byte_budget = fixed_byte_size + one_child_bytes;
        ctx.directory_snapshot_cache = Arc::new(
            super::directory_cache::DirectorySnapshotCache::new(1, byte_budget),
        );
        let handle = StudioFileHandle::new(ROOT_INO, true, 0, OpenFlags::RDONLY);

        let lock = handle
            .dir_buffer
            .acquire(true, None)
            .expect("acquire directory buffer");
        ctx.populate_directory_buffer(&handle, &lock)
            .expect("populate directory and fall back after the cached prefix");
        drop(lock);

        let stats = ctx.directory_snapshot_cache.snapshot();
        assert_eq!(stats.misses, 1);
        assert_eq!(stats.occupancy_entries, 0);
        assert_eq!(stats.occupancy_bytes, 0);
    }

    #[test]
    fn directory_snapshot_cache_rejects_regressed_namespace_epochs() {
        let cache = super::directory_cache::DirectorySnapshotCache::new(4, 256);
        let key = super::directory_cache::DirectorySnapshotCacheKey::for_test(11);
        let current = cache_observation(3, 0);
        let stale = cache_observation(2, 0);

        assert!(cache.insert(
            key,
            current,
            super::directory_cache::DirectorySnapshot::empty_for_test(64),
        ));
        assert!(cache.lookup(&key, stale).is_none());
        assert!(!cache.insert(
            key,
            stale,
            super::directory_cache::DirectorySnapshot::empty_for_test(64),
        ));
        assert!(cache.lookup(&key, current).is_some());

        let stats = cache.snapshot();
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.misses, 1);
        assert_eq!(stats.occupancy_entries, 1);
        assert_eq!(stats.invalidations, 1);
    }

    #[test]
    fn repeated_directory_population_reuses_snapshot_until_attribute_invalidation() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("read-directory-snapshot-cache");
        let created = vfs
            .create(ROOT_INO, b"snapshot-cache.txt", 1000, 1000, 0o644)
            .expect("create file");
        let handle = StudioFileHandle::new(ROOT_INO, true, 0, OpenFlags::RDONLY);

        let lock = handle
            .dir_buffer
            .acquire(true, None)
            .expect("acquire first directory buffer");
        ctx.populate_directory_buffer(&handle, &lock)
            .expect("populate first directory buffer");
        drop(lock);
        let first = ctx.directory_snapshot_cache.snapshot();
        assert_eq!(first.misses, 1);
        assert_eq!(first.hits, 0);

        let lock = handle
            .dir_buffer
            .acquire(true, None)
            .expect("acquire second directory buffer");
        ctx.populate_directory_buffer(&handle, &lock)
            .expect("populate second directory buffer");
        drop(lock);
        let second = ctx.directory_snapshot_cache.snapshot();
        assert_eq!(second.misses, 1);
        assert_eq!(second.hits, 1);

        vfs.setattr(
            created.ino,
            SetattrArgs {
                mode: Some(0o600),
                ..SetattrArgs::default()
            },
        )
        .expect("invalidate child attributes");

        let lock = handle
            .dir_buffer
            .acquire(true, None)
            .expect("acquire post-invalidation directory buffer");
        ctx.populate_directory_buffer(&handle, &lock)
            .expect("populate post-invalidation directory buffer");
        let third = ctx.directory_snapshot_cache.snapshot();
        assert_eq!(third.misses, 2);
        assert!(third.invalidations >= 1);
    }

    #[test]
    fn read_directory_skips_dangling_probe_entry_without_error() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("read-directory-dangling-probe");
        let probe = vfs
            .meta()
            .create_file(ROOT_INO, b"dangling-probe", 0, 0, 0o644)
            .expect("seed probe file");
        vfs.meta()
            .remove_attr(probe.ino)
            .expect("remove attr while leaving probe dentry");
        let handle = StudioFileHandle::new(ROOT_INO, true, 0, OpenFlags::RDONLY);
        let lock = handle
            .dir_buffer
            .acquire(true, None)
            .expect("acquire directory buffer");

        ctx.populate_directory_buffer(&handle, &lock)
            .expect("populate directory buffer");

        let raw_entries = vfs.meta().readdir(ROOT_INO).expect("raw root readdir");
        assert!(
            raw_entries
                .iter()
                .any(|entry| entry.name == b"dangling-probe"),
            "setup should leave the dangling probe dentry in raw metadata"
        );
        let entries_with_attrs = vfs
            .readdir_with_attrs(ROOT_INO)
            .expect("visible root readdir");
        let dangling_entry = entries_with_attrs
            .iter()
            .find(|entry| entry.entry.name == b"dangling-probe")
            .expect("batched readdir should keep the dangling dentry");
        assert!(
            dangling_entry.attr.is_none(),
            "directory buffer population should skip dangling entries without attrs"
        );
    }

    #[test]
    fn winfsp_os_cache_observability_tracks_cacheable_open_and_read_miss() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("winfsp-os-cache-observability");
        assert!(wait_until(Duration::from_secs(1), || vfs.coherence_allows_os_cache()));
        let attr = vfs
            .create(ROOT_INO, b"cacheable-read.txt", 0, 0, 0o644)
            .expect("create file");
        let mut handle = StudioFileHandle::new(attr.ino, false, 1, OpenFlags::RDONLY);

        let disable_os_cache = ctx.should_disable_os_cache_for_handle(&handle, false, 0, 0);
        handle.set_disable_os_cache(disable_os_cache);
        vfs.note_winfsp_os_cache_open(disable_os_cache);
        vfs.record_winfsp_read_callback_observability(4096, Duration::from_millis(2));
        handle.record_read_callback(4096);
        if !handle.disable_os_cache {
            vfs.note_winfsp_os_cache_miss_read(4096);
        }

        let callbacks = vfs.write_path_observability_snapshot().winfsp_callbacks;
        assert_eq!(callbacks.read, 1);
        assert_eq!(callbacks.read_bytes, 4096);
        assert_eq!(callbacks.read_total_ns, 2_000_000);
        assert_eq!(callbacks.os_cache_enabled_open, 1);
        assert_eq!(callbacks.os_cache_disabled_open, 0);
        assert_eq!(callbacks.os_cache_miss_read_callbacks, 1);
        assert_eq!(callbacks.os_cache_miss_read_bytes, 4096);
    }

    #[test]
    fn conservative_metadata_policy_disables_healthy_read_only_cache_admission() {
        let (_tmp, vfs, ctx, _queue) = make_test_context_with_cache_policy(
            "conservative-metadata-cache",
            WinfspMetadataCachePolicy::Conservative,
        );
        assert!(wait_until(Duration::from_secs(1), || vfs.coherence_allows_os_cache()));

        let handle = StudioFileHandle::new(42, false, 1, OpenFlags::RDONLY);

        assert!(ctx.should_disable_os_cache_for_handle(&handle, false, 0, 0));
    }

    #[test]
    fn conservative_metadata_policy_disables_open_callback_cache_admission() {
        let (_tmp, vfs, ctx, _queue) = make_test_context_with_cache_policy(
            "conservative-metadata-open",
            WinfspMetadataCachePolicy::Conservative,
        );
        assert!(wait_until(Duration::from_secs(1), || vfs.coherence_allows_os_cache()));
        vfs.create(ROOT_INO, b"conservative-open.txt", 0, 0, 0o644)
            .expect("create file");

        let file_name = U16CString::from_str(r"\conservative-open.txt").expect("u16 path");
        let mut file_info = empty_open_file_info();
        let handle = <StudioFsContext as FileSystemContext>::open(
            &ctx,
            file_name.as_ucstr(),
            0,
            FILE_GENERIC_READ_ACCESS,
            &mut file_info,
        )
        .expect("open existing file with conservative metadata policy");

        assert!(handle.disable_os_cache);
        assert_eq!(winfsp_callbacks(&vfs).os_cache_disabled_open, 1);
        <StudioFsContext as FileSystemContext>::close(&ctx, handle);
    }

    #[test]
    fn winfsp_file_cache_policy_tracks_write_intent() {
        for (is_dir, open_flags, truncates_on_open, create_options, file_attributes, expected) in [
            (false, OpenFlags::RDONLY, false, 0, 0, false),
            (false, OpenFlags::WRONLY, false, 0, 0, true),
            (false, OpenFlags::RDWR, false, 0, 0, true),
            (false, OpenFlags::RDWR, true, 0, 0, true),
            (
                false,
                OpenFlags::RDWR,
                false,
                FILE_WRITE_THROUGH_CREATE_OPTION,
                0,
                true,
            ),
            (
                false,
                OpenFlags::RDONLY,
                false,
                0,
                FILE_FLAG_WRITE_THROUGH_ATTRIBUTE,
                false,
            ),
            (
                false,
                OpenFlags::RDWR,
                false,
                0,
                FILE_FLAG_WRITE_THROUGH_ATTRIBUTE,
                true,
            ),
            (
                false,
                OpenFlags::RDONLY,
                false,
                0,
                FILE_FLAG_NO_BUFFERING_ATTRIBUTE,
                true,
            ),
            (
                true,
                OpenFlags::WRONLY,
                true,
                FILE_WRITE_THROUGH_CREATE_OPTION,
                FILE_FLAG_WRITE_THROUGH_ATTRIBUTE,
                false,
            ),
            (
                true,
                OpenFlags::RDWR,
                true,
                FILE_WRITE_THROUGH_CREATE_OPTION,
                FILE_FLAG_WRITE_THROUGH_ATTRIBUTE,
                false,
            ),
        ] {
            assert_eq!(
                should_disable_winfsp_file_cache(
                    is_dir,
                    open_flags,
                    truncates_on_open,
                    create_options,
                    file_attributes,
                ),
                expected
            );
        }
    }

    #[test]
    fn read_only_open_uses_vfs_readahead_owner() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("read-only-vfs-readahead");
        vfs.create(ROOT_INO, b"read-only.txt", 0, 0, 0o644)
            .expect("create file");

        let file_name = U16CString::from_str(r"\read-only.txt").expect("u16 path");
        let mut file_info = empty_open_file_info();
        let handle = <StudioFsContext as FileSystemContext>::open(
            &ctx,
            file_name.as_ucstr(),
            0,
            FILE_GENERIC_READ_ACCESS,
            &mut file_info,
        )
        .expect("open existing file read-only");

        assert_eq!(
            vfs.read_ahead_owner(handle.fh),
            Some(ReadAheadOwner::Vfs),
            "WinFSP cacheable read-only handles still need VFS prefetch for the local payload cache"
        );

        <StudioFsContext as FileSystemContext>::close(&ctx, handle);
    }

    #[test]
    fn attribute_only_open_skips_vfs_eager_prefetch() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("attribute-only-no-prefetch");
        vfs.create(ROOT_INO, b"stat-only.txt", 0, 0, 0o644)
            .expect("create file");

        let file_name = U16CString::from_str(r"\stat-only.txt").expect("u16 path");
        let mut file_info = empty_open_file_info();
        // Rename/stat opens carry DELETE or READ_ATTRIBUTES without FILE_READ_DATA.
        let handle = <StudioFsContext as FileSystemContext>::open(
            &ctx,
            file_name.as_ucstr(),
            0,
            0x0001_0000 | FILE_READ_ATTRIBUTES_ACCESS | SYNCHRONIZE_ACCESS,
            &mut file_info,
        )
        .expect("open existing file for attributes");

        assert_eq!(
            vfs.read_ahead_owner(handle.fh),
            Some(ReadAheadOwner::Kernel)
        );

        <StudioFsContext as FileSystemContext>::close(&ctx, handle);
    }

    #[test]
    fn uncached_read_only_open_enables_sequential_ram_readahead() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("uncached-ram-readahead");
        assert!(wait_until(Duration::from_secs(1), || vfs.coherence_allows_os_cache()));
        vfs.create(ROOT_INO, b"frames.bin", 0, 0, 0o644)
            .expect("create file");
        let file_name = U16CString::from_str(r"\frames.bin").expect("u16 path");
        let open = |create_options, access| {
            <StudioFsContext as FileSystemContext>::open(
                &ctx,
                file_name.as_ucstr(),
                create_options,
                access,
                &mut empty_open_file_info(),
            )
            .expect("open existing file")
        };

        let uncached = open(
            FILE_NO_INTERMEDIATE_BUFFERING_CREATE_OPTION,
            FILE_GENERIC_READ_ACCESS,
        );
        assert!(uncached.disable_os_cache);
        assert!(vfs.sequential_ram_readahead_enabled(uncached.fh));

        let cached = open(0, FILE_GENERIC_READ_ACCESS);
        assert!(!cached.disable_os_cache);
        assert!(
            !vfs.sequential_ram_readahead_enabled(cached.fh),
            "cache-manager read-ahead serves cached handles"
        );

        let writer = open(
            FILE_NO_INTERMEDIATE_BUFFERING_CREATE_OPTION,
            FILE_GENERIC_READ_ACCESS | FILE_GENERIC_WRITE_ACCESS,
        );
        assert!(!vfs.sequential_ram_readahead_enabled(writer.fh));

        for handle in [uncached, cached, writer] {
            <StudioFsContext as FileSystemContext>::close(&ctx, handle);
        }
    }

    #[test]
    fn read_only_context_rejects_write_data_and_append_data_opens() {
        let (_tmp, vfs, mut ctx, _queue) = make_test_context("read-only-write-access");
        ctx.read_only = true;
        vfs.create(ROOT_INO, b"read-only.txt", 0, 0, 0o644)
            .expect("create file");

        let path = U16CString::from_str(r"\read-only.txt").expect("u16 path");
        for access in [FILE_WRITE_DATA_ACCESS, FILE_APPEND_DATA_ACCESS] {
            let mut file_info = empty_open_file_info();
            let status = match <StudioFsContext as FileSystemContext>::open(
                &ctx,
                path.as_ucstr(),
                0,
                access,
                &mut file_info,
            ) {
                Ok(handle) => {
                    <StudioFsContext as FileSystemContext>::close(&ctx, handle);
                    panic!("read-only context accepted write access {access:#x}");
                }
                Err(error) => error.to_ntstatus(),
            };
            assert_eq!(status, STATUS_ACCESS_DENIED.0);
        }
    }

    #[test]
    fn non_truncating_readwrite_open_disables_winfsp_file_cache() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("readwrite-open-disables-cache");
        vfs.create(ROOT_INO, b"existing.txt", 0, 0, 0o644)
            .expect("create existing file");

        let file_name = U16CString::from_str(r"\existing.txt").expect("u16 path");
        let mut file_info = empty_open_file_info();
        let handle = <StudioFsContext as FileSystemContext>::open(
            &ctx,
            file_name.as_ucstr(),
            0,
            FILE_GENERIC_READ_ACCESS | FILE_GENERIC_WRITE_ACCESS,
            &mut file_info,
        )
        .expect("open existing file read-write");

        assert_eq!(handle.open_flags.bits(), OpenFlags::RDWR.bits());
        assert!(
            handle.disable_os_cache,
            "all write-capable opens must bypass cache-manager writeback"
        );
        assert_eq!(
            vfs.read_ahead_owner(handle.fh),
            Some(ReadAheadOwner::Vfs),
            "write-capable handles must retain VFS readahead ownership"
        );
    }

    #[test]
    fn truncating_readwrite_open_disables_winfsp_file_cache() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("truncate-open-disables-cache");
        vfs.create(ROOT_INO, b"existing.txt", 0, 0, 0o644)
            .expect("create existing file");

        let file_name = U16CString::from_str(r"\existing.txt").expect("u16 path");
        let mut file_info = empty_open_file_info();
        let handle = <StudioFsContext as FileSystemContext>::open(
            &ctx,
            file_name.as_ucstr(),
            0x0500_0000,
            FILE_GENERIC_READ_ACCESS | FILE_GENERIC_WRITE_ACCESS,
            &mut file_info,
        )
        .expect("open existing file with truncate disposition");

        assert_eq!(handle.open_flags.bits(), OpenFlags::RDWR.bits());
        assert!(
            handle.disable_os_cache,
            "overwrite/truncate opens must not keep a stale cached file image"
        );
    }

    #[test]
    fn byos_file_data_bypasses_healthy_read_only_cache() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("byos-file-cache");
        assert!(wait_until(Duration::from_secs(1), || vfs.coherence_allows_os_cache()));
        let attr = vfs.create(ROOT_INO, b"ordinary", 0, 0, 0o644).unwrap();
        let projected = StudioFileHandle::new(6 << 61, false, 1, OpenFlags::RDONLY);
        let ordinary = StudioFileHandle::new(attr.ino, false, 2, OpenFlags::RDONLY);
        assert!(ctx.should_disable_os_cache_for_handle(&projected, false, 0, 0));
        assert!(!ctx.should_disable_os_cache_for_handle(&ordinary, false, 0, 0));
    }

    #[test]
    fn remote_file_invalidation_keeps_read_only_file_handles_cached() {
        let (_tmp, vfs, ctx, queue) = make_test_context("remote_file_notify_cached");
        assert!(wait_until(Duration::from_secs(1), || vfs.coherence_allows_os_cache()));
        let attr = vfs
            .create(ROOT_INO, b"remote-invalidated.txt", 0, 0, 0o644)
            .expect("create file");
        let read_handle = StudioFileHandle::new(attr.ino, false, 1, OpenFlags::RDONLY);
        let dir_handle = StudioFileHandle::new(ROOT_INO, true, 2, OpenFlags::RDONLY);

        assert!(!ctx.should_disable_os_cache_for_handle(&read_handle, false, 0, 0));
        assert!(!ctx.should_disable_os_cache_for_handle(&dir_handle, false, 0, 0));
        queue.push(attr.ino);

        let notifications = ctx.should_notify().expect("pending WinFSP notification");
        assert!(
            notifications
                .iter()
                .any(|notification| notification.ino == attr.ino)
        );

        assert!(!ctx.should_disable_os_cache_for_handle(&read_handle, false, 0, 0));
        assert!(!ctx.should_disable_os_cache_for_handle(&dir_handle, false, 0, 0));
    }

    #[test]
    fn remote_file_invalidation_enqueues_before_notify_timer_drains() {
        let (_tmp, vfs, _ctx, queue) = make_test_context("remote_file_notify_enqueue");
        let attr = vfs
            .create(
                ROOT_INO,
                b"remote-invalidated-before-notify.txt",
                0,
                0,
                0o644,
            )
            .expect("create file");
        let invalidator = WinfspKernelInvalidator::new(queue.clone());

        invalidator.inval_inode(attr.ino);
        assert_eq!(queue.drain(), vec![attr.ino]);
    }

    #[test]
    fn stopped_coherence_forces_conservative_cache_admission() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("coherence-stopped-cache");
        let runtime = ctx
            ._test_runtime
            .as_ref()
            .expect("test runtime retained")
            .clone();
        runtime
            .block_on(vfs.shutdown(Duration::ZERO))
            .expect("shutdown VFS");

        let handle = StudioFileHandle::new(42, false, 1, OpenFlags::RDONLY);
        assert!(ctx.should_disable_os_cache_for_handle(&handle, false, 0, 0));
        assert_eq!(
            vfs.coherence_health_snapshot().state,
            studiofs_vfs::CoherenceHealthState::Stopped
        );
    }

    #[test]
    fn invalidation_queue_reports_pending_delivery_age() {
        let (_tmp, _vfs, _ctx, queue) = make_test_context("coherence-delivery-age");
        assert_eq!(queue.pending_delivery_age_ms(), None);
        queue.push(42);
        assert!(queue.pending_delivery_age_ms().is_some());
        queue.drain();
        assert_eq!(queue.pending_delivery_age_ms(), None);
    }

    #[test]
    fn invalidation_queue_reports_inflight_delivery_age() {
        let (_tmp, vfs, ctx, queue) = make_test_context("coherence-inflight-delivery-age");
        let file = vfs
            .create(ROOT_INO, b"inflight-age.txt", 0, 0, 0o644)
            .expect("create file");
        queue.push_deleted_path(
            file.ino,
            r"\inflight-age.txt".to_string(),
            FileType::RegularFile,
        );

        let prepared = ctx.should_notify().expect("prepared notification");
        assert!(
            queue.pending_delivery_age_ms().is_some(),
            "an in-flight NotifyBegin batch must remain visible to the health budget"
        );
        drop(prepared);
        queue.drain();
        assert_eq!(queue.pending_delivery_age_ms(), None);
    }

    #[test]
    fn winfsp_create_disposition_identifies_truncate_on_existing_open() {
        assert!(should_truncate_existing_file_on_open(
            0x0400_0000,
            OpenFlags::WRONLY
        ));
        assert!(should_truncate_existing_file_on_open(
            0x0500_0000,
            OpenFlags::WRONLY
        ));
        assert!(should_truncate_existing_file_on_open(
            0x0500_0000,
            OpenFlags::RDWR
        ));
        assert!(!should_truncate_existing_file_on_open(
            0x0000_0000,
            OpenFlags::WRONLY
        ));
        assert!(!should_truncate_existing_file_on_open(
            0x0100_0000,
            OpenFlags::WRONLY
        ));
        assert!(!should_truncate_existing_file_on_open(
            0x0300_0000,
            OpenFlags::WRONLY
        ));
        assert!(!should_truncate_existing_file_on_open(
            0x0300_0062,
            OpenFlags::WRONLY
        ));
        assert!(!should_truncate_existing_file_on_open(
            0x0300_0062,
            OpenFlags::RDWR
        ));
    }

    #[test]
    fn winfsp_open_overwrite_disposition_truncates_existing_file_before_write() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("open-overwrite-truncates");
        let attr = vfs
            .create(ROOT_INO, b"open-overwrite.txt", 0, 0, 0o644)
            .expect("create existing file");
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.write(attr.ino, 0, b"old-payload-tail").await }
        })
        .expect("seed existing contents");
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.flush(attr.ino).await }
        })
        .expect("flush existing contents");

        let file_name = U16CString::from_str(r"\open-overwrite.txt").expect("u16 path");
        let mut file_info = empty_open_file_info();
        let handle = <StudioFsContext as FileSystemContext>::open(
            &ctx,
            file_name.as_ucstr(),
            0x0500_0000,
            FILE_GENERIC_WRITE_ACCESS,
            &mut file_info,
        )
        .expect("open existing file with FILE_OVERWRITE disposition");

        assert_eq!(
            vfs.getattr(attr.ino)
                .expect("attr after overwrite open")
                .size,
            0,
            "FILE_OVERWRITE open should synchronously truncate the logical EOF"
        );

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.write(attr.ino, 0, b"new").await }
        })
        .expect("write shorter replacement");
        let readback = ctx
            .spawn_wait({
                let vfs = vfs.clone();
                async move { vfs.read(attr.ino, 0, 32).await }
            })
            .expect("read replacement");
        assert_eq!(readback.as_ref(), b"new");

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(handle.fh).await }
        })
        .expect("release handle");
    }

    #[test]
    fn winfsp_create_overwrite_if_collision_opens_and_truncates_existing_file() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("create-overwrite-if-collision");
        let attr = vfs
            .create(ROOT_INO, b"create-overwrite-if.txt", 0, 0, 0o644)
            .expect("create existing file");
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.write(attr.ino, 0, b"old-payload-tail").await }
        })
        .expect("seed existing contents");
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.flush(attr.ino).await }
        })
        .expect("flush existing contents");

        let file_name = U16CString::from_str(r"\create-overwrite-if.txt").expect("u16 path");
        let mut file_info = empty_open_file_info();
        let handle = <StudioFsContext as FileSystemContext>::create(
            &ctx,
            file_name.as_ucstr(),
            0x0500_0000,
            FILE_GENERIC_WRITE_ACCESS,
            0,
            None,
            0,
            None,
            false,
            &mut file_info,
        )
        .expect("CREATE_ALWAYS should open and truncate an existing regular file");

        assert_eq!(
            handle.ino, attr.ino,
            "collision fallback must open the existing inode"
        );
        assert_eq!(
            vfs.getattr(attr.ino)
                .expect("attr after create overwrite-if")
                .size,
            0,
            "FILE_OVERWRITE_IF create fallback should synchronously truncate the logical EOF"
        );

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(handle.fh).await }
        })
        .expect("release handle");
    }

    #[test]
    fn winfsp_regular_file_and_directory_create_complete_deferred_namespace_admission() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("deferred-create-routing");

        let file_name = U16CString::from_str(r"\deferred-file.txt").expect("u16 file path");
        let mut file_info = empty_open_file_info();
        let file = <StudioFsContext as FileSystemContext>::create(
            &ctx,
            file_name.as_ucstr(),
            FILE_CREATE_DISPOSITION << CREATE_DISPOSITION_SHIFT,
            FILE_GENERIC_READ_ACCESS | FILE_GENERIC_WRITE_ACCESS,
            0,
            None,
            0,
            None,
            false,
            &mut file_info,
        )
        .expect("create deferred regular file");

        let directory_name =
            U16CString::from_str(r"\deferred-directory").expect("u16 directory path");
        let mut directory_info = empty_open_file_info();
        let directory = <StudioFsContext as FileSystemContext>::create(
            &ctx,
            directory_name.as_ucstr(),
            (FILE_CREATE_DISPOSITION << CREATE_DISPOSITION_SHIFT) | FILE_DIRECTORY_FILE_OPTION,
            FILE_GENERIC_READ_ACCESS | FILE_GENERIC_WRITE_ACCESS,
            0,
            None,
            0,
            None,
            false,
            &mut directory_info,
        )
        .expect("create deferred directory");

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move {
                vfs.fsync(file.ino, false).await?;
                vfs.fsync(directory.ino, false).await
            }
        })
        .expect("wait for both deferred namespace commits");

        assert_eq!(
            vfs.meta()
                .lookup(ROOT_INO, b"deferred-file.txt")
                .expect("deferred file should be persisted")
                .ino,
            file.ino
        );
        assert_eq!(
            vfs.meta()
                .lookup(ROOT_INO, b"deferred-directory")
                .expect("deferred directory should be persisted")
                .ino,
            directory.ino
        );

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move {
                vfs.release_fh(file.fh).await?;
                vfs.release_fh(directory.fh).await
            }
        })
        .expect("release created handles");
    }

    #[test]
    fn winfsp_create_overwrite_if_write_through_publishes_replacement_payload() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("overwrite-if-write-through-replacement");
        let attr = vfs
            .create(ROOT_INO, b"overwrite-replacement.txt", 0, 0, 0o644)
            .expect("create existing file");
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.write(attr.ino, 0, b"old-payload-tail").await }
        })
        .expect("seed existing contents");
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.flush(attr.ino).await }
        })
        .expect("flush existing contents");

        let file_name = U16CString::from_str(r"\overwrite-replacement.txt").expect("u16 path");
        let mut open_file_info = empty_open_file_info();
        let overwrite_if_create_options = FILE_OVERWRITE_IF_DISPOSITION << CREATE_DISPOSITION_SHIFT;
        let handle = <StudioFsContext as FileSystemContext>::create(
            &ctx,
            file_name.as_ucstr(),
            overwrite_if_create_options,
            FILE_GENERIC_READ_ACCESS | FILE_GENERIC_WRITE_ACCESS,
            FILE_FLAG_WRITE_THROUGH_ATTRIBUTE,
            None,
            0,
            None,
            false,
            &mut open_file_info,
        )
        .expect("CREATE_ALWAYS should open and truncate an existing regular file");
        assert_eq!(handle.ino, attr.ino);
        assert_eq!(
            handle.write_local_sync_policy,
            LocalSyncPolicy::WriteThrough
        );

        let replacement = b"replacement-payload";
        let mut file_info = winfsp::filesystem::FileInfo::default();
        let written = <StudioFsContext as FileSystemContext>::write(
            &ctx,
            &handle,
            replacement,
            0,
            false,
            false,
            &mut file_info,
        )
        .expect("write replacement through WinFSP callback");
        assert_eq!(written, replacement.len() as u32);

        let readback = ctx
            .spawn_wait({
                let vfs = vfs.clone();
                async move { vfs.read(handle.ino, 0, replacement.len() as u32).await }
            })
            .expect("read replacement");
        assert_eq!(readback.as_ref(), replacement);

        let attr_after_write = vfs.getattr(attr.ino).expect("attr after replacement write");
        assert_eq!(attr_after_write.size, replacement.len() as u64);
        assert!(
            !vfs.pending_uploads_for_inode(attr.ino).is_empty(),
            "write-through overwrite replacement must queue upload work before publication"
        );

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(handle.fh).await }
        })
        .expect("release handle");
    }

    #[test]
    fn filetime_omits_sentinels_and_unrepresentable_nanoseconds() {
        const EPOCH: u64 = 116_444_736_000_000_000;
        let last = EPOCH + i64::MAX as u64 / 100;
        for ft in [0, u64::MAX, u64::MAX - 1, last + 1, u64::MAX - 2] {
            assert!(matches!(super::filetime_to_timespec(ft), TimeSpec::Omit));
        }
        assert!(
            matches!(super::filetime_to_timespec(last), TimeSpec::Set(n) if n == i64::MAX / 100 * 100)
        );
        assert!(matches!(
            super::filetime_to_timespec(EPOCH + 1),
            TimeSpec::Set(100)
        ));
    }

    #[test]
    fn winfsp_runtime_stats_create_disables_os_cache() {
        let (_tmp, _vfs, ctx, _queue) = make_test_context("runtime-stats-create-cache-policy");
        let file_name = U16CString::from_str(r"\.studiofs-runtime-stats").expect("u16 path");
        let mut file_info = empty_open_file_info();

        let handle = <StudioFsContext as FileSystemContext>::create(
            &ctx,
            file_name.as_ucstr(),
            0x0100_0000,
            FILE_GENERIC_READ_ACCESS,
            0,
            None,
            0,
            None,
            false,
            &mut file_info,
        )
        .expect("runtime stats create/open path");

        assert!(handle.disable_os_cache);
    }

    #[test]
    fn winfsp_runtime_stats_path_accepts_windows_root_component_forms() {
        for path in [
            r"\.studiofs-runtime-stats",
            r"/.studiofs-runtime-stats",
            r"\.STUDIOFS-RUNTIME-STATS",
            r"\.studiofs-runtime-stats.",
            r"\.studiofs-runtime-stats ",
        ] {
            let file_name = U16CString::from_str(path).expect("u16 path");

            assert!(
                is_runtime_stats_windows_path(file_name.as_ucstr()),
                "expected {path:?} to resolve to the runtime stats surface"
            );
        }
    }

    #[test]
    fn winfsp_runtime_stats_path_rejects_nested_components() {
        for path in [
            r"\child\.studiofs-runtime-stats",
            r"\.studiofs-runtime-stats\child",
            r"\.studiofs-runtime-stats\",
        ] {
            let file_name = U16CString::from_str(path).expect("u16 path");

            assert!(
                !is_runtime_stats_windows_path(file_name.as_ucstr()),
                "expected {path:?} to remain a normal namespace path"
            );
        }
    }

    #[test]
    fn winfsp_runtime_stats_path_rejects_normal_paths_before_string_allocation() {
        for path in [r"\child", r"/child", r"child", r"runtime-stats"] {
            let file_name = U16CString::from_str(path).expect("u16 path");

            assert!(
                !is_runtime_stats_windows_path(file_name.as_ucstr()),
                "expected {path:?} to remain a normal namespace path"
            );
        }
    }

    #[test]
    fn lossy_utf16_path_decoder_matches_widestring_for_short_and_long_paths() {
        let short_path =
            U16CString::from_vec(vec![b'\\' as u16, 0xd83d, 0xdc96, 0xd800]).expect("utf16 path");
        assert_eq!(
            with_lossy_utf16_path(short_path.as_ucstr(), str::to_owned),
            String::from_utf16_lossy(short_path.as_ucstr().as_slice())
        );

        let long_path = format!(r"\{}", "a".repeat(PATH_STACK_BUFFER_BYTES));
        let long_path = U16CString::from_str(&long_path).expect("long utf16 path");
        assert_eq!(
            with_lossy_utf16_path(long_path.as_ucstr(), str::to_owned),
            long_path.to_string_lossy()
        );
    }

    #[test]
    fn winfsp_runtime_stats_open_disables_os_cache() {
        let (_tmp, _vfs, ctx, _queue) = make_test_context("runtime-stats-open-cache-policy");
        let file_name = U16CString::from_str(r"\.studiofs-runtime-stats").expect("u16 path");
        let mut file_info = empty_open_file_info();

        let handle = <StudioFsContext as FileSystemContext>::open(
            &ctx,
            file_name.as_ucstr(),
            0,
            FILE_GENERIC_READ_ACCESS,
            &mut file_info,
        )
        .expect("runtime stats open path");

        assert!(handle.disable_os_cache);
    }

    #[test]
    fn winfsp_runtime_stats_async_read_serves_open_snapshot() {
        let (_tmp, _vfs, ctx, _queue) = make_test_context("runtime-stats-async-read");
        let file_name = U16CString::from_str(r"\.studiofs-runtime-stats").expect("u16 path");
        let mut file_info = empty_open_file_info();
        let handle = <StudioFsContext as FileSystemContext>::open(
            &ctx,
            file_name.as_ucstr(),
            0,
            FILE_GENERIC_READ_ACCESS,
            &mut file_info,
        )
        .expect("runtime stats open path");
        let snapshot = handle
            .runtime_stats_snapshot
            .clone()
            .expect("open captures a snapshot");

        let mut buf = vec![0; snapshot.len() + 16];
        let n = ctx
            .rt
            .block_on(AsyncFileSystemContext::read_async(
                &ctx, &handle, &mut buf, 0,
            ))
            .expect("runtime stats read_async");

        assert_eq!(&buf[..n as usize], snapshot.as_slice());

        // A zero-byte success inside the reported size can make a reader retry forever.
        for offset in [snapshot.len() as u64, RUNTIME_STATS_FILE_REPORTED_SIZE - 1] {
            let status = ctx
                .rt
                .block_on(AsyncFileSystemContext::read_async(
                    &ctx, &handle, &mut buf, offset,
                ))
                .expect_err("read past the snapshot must report end of file")
                .to_ntstatus();
            assert_eq!(status, STATUS_END_OF_FILE.0);
        }
    }

    #[test]
    fn winfsp_runtime_stats_open_accepts_windows_normalized_component() {
        let (_tmp, _vfs, ctx, _queue) = make_test_context("runtime-stats-open-normalized");
        let file_name = U16CString::from_str(r"\.studiofs-runtime-stats.").expect("u16 path");
        let mut file_info = empty_open_file_info();

        let handle = <StudioFsContext as FileSystemContext>::open(
            &ctx,
            file_name.as_ucstr(),
            0,
            FILE_GENERIC_READ_ACCESS,
            &mut file_info,
        )
        .expect("runtime stats normalized open path");

        assert!(handle.disable_os_cache);
    }

    #[test]
    fn winfsp_zero_allocation_size_truncates_existing_file_before_write() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("zero-allocation-truncates");
        let attr = vfs
            .create(ROOT_INO, b"zero-allocation.txt", 0, 0, 0o644)
            .expect("create existing file");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open existing file");
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.write(attr.ino, 0, b"old-payload-tail").await }
        })
        .expect("seed existing contents");
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.flush(attr.ino).await }
        })
        .expect("flush existing contents");

        let handle = StudioFileHandle::new(attr.ino, false, fh, OpenFlags::RDWR);
        let mut file_info = winfsp::filesystem::FileInfo::default();
        <StudioFsContext as FileSystemContext>::set_file_size(
            &ctx,
            &handle,
            0,
            true,
            &mut file_info,
        )
        .expect("zero allocation-size request should truncate logical EOF");

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.write(attr.ino, 0, b"new").await }
        })
        .expect("write shorter replacement");
        let readback = ctx
            .spawn_wait({
                let vfs = vfs.clone();
                async move { vfs.read(attr.ino, 0, 32).await }
            })
            .expect("read replacement");
        assert_eq!(readback.as_ref(), b"new");

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(fh).await }
        })
        .expect("release handle");
    }

    #[test]
    fn async_sparse_eof_growth_reads_zeros_and_keeps_later_writes() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("async-sparse-eof-growth");
        let attr = vfs
            .create(ROOT_INO, b"sparse-eof.bin", 0, 0, 0o644)
            .expect("create");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file");
        let handle = StudioFileHandle::new(attr.ino, false, fh, OpenFlags::RDWR);
        let write = |data: &[u8], offset: u64| {
            let mut file_info = winfsp::filesystem::FileInfo::default();
            ctx.rt
                .block_on(AsyncFileSystemContext::write_async(
                    &ctx,
                    &handle,
                    data,
                    offset,
                    false,
                    false,
                    &mut file_info,
                ))
                .expect("write_async")
        };
        let read_with = |handle: &StudioFileHandle, offset: u64, len: usize| {
            let mut buf = vec![0xEE; len];
            let n = ctx
                .rt
                .block_on(AsyncFileSystemContext::read_async(
                    &ctx, handle, &mut buf, offset,
                ))
                .expect("read_async");
            buf.truncate(n as usize);
            buf
        };
        let read = |offset: u64, len: usize| read_with(&handle, offset, len);
        let set_size = |size: u64| {
            let mut file_info = winfsp::filesystem::FileInfo::default();
            <StudioFsContext as FileSystemContext>::set_file_size(
                &ctx,
                &handle,
                size,
                false,
                &mut file_info,
            )
            .expect("set_file_size");
        };

        // Shrink then grow, so stale payload bytes past the old EOF could leak.
        assert_eq!(write(&[0xAB; 2048], 0), 2048);
        set_size(1024);
        set_size(2048);
        set_size(4096);

        assert_eq!(read(0, 1024), vec![0xAB; 1024]);
        assert_eq!(
            read(1024, 3072),
            vec![0; 3072],
            "extended EOF range must read as zeros"
        );
        assert_eq!(
            read(3584, 1024),
            vec![0; 512],
            "read across the new EOF is short"
        );
        assert!(read(4096, 16).is_empty());

        // The zeros come from the VFS, so a sibling reader sees them too.
        let reader_fh = vfs
            .open_file(attr.ino, OpenFlags::RDONLY, false)
            .expect("open reader");
        let reader = StudioFileHandle::new(attr.ino, false, reader_fh, OpenFlags::RDONLY);
        assert_eq!(read_with(&reader, 1024, 3072), vec![0; 3072]);

        assert_eq!(write(b"fresh", 2048), 5);
        assert_eq!(
            read(2048, 5),
            b"fresh",
            "a write into the range must not be masked"
        );
        assert_eq!(read(1024, 1024), vec![0; 1024]);
        assert_eq!(read_with(&reader, 2048, 5), b"fresh");

        for fh in [reader_fh, fh] {
            ctx.spawn_wait({
                let vfs = vfs.clone();
                async move { vfs.release_fh(fh).await }
            })
            .expect("release handle");
        }
    }

    #[test]
    fn sfs1365_admitted_read_error_returns_no_bytes() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("async-read-missing");
        let missing = StudioFileHandle::new(999_999, false, 0, OpenFlags::RDONLY);
        let mut buffer = [0; 8];
        let result = ctx.rt.block_on(AsyncFileSystemContext::read_async(
            &ctx,
            &missing,
            &mut buffer,
            0,
        ));
        assert!(result.is_err());
        let bridge = vfs.runtime_stats_snapshot().bridge.counters;
        assert_eq!(bridge["winfsp_read_admitted"].value, 1);
        assert_eq!(bridge["winfsp_read_rejected"].value, 0);
        assert_eq!(bridge["winfsp_read_returns"].value, 1);
        assert_eq!(bridge["winfsp_read_return_errors"].value, 1);
        assert_eq!(bridge["winfsp_read_return_bytes"].value, 0);
    }

    #[test]
    fn async_read_records_callback_observability() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("async-read-observability");
        let attr = vfs
            .create(ROOT_INO, b"observed-read.txt", 0, 0, 0o644)
            .expect("create");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file");
        let handle = StudioFileHandle::new(attr.ino, false, fh, OpenFlags::RDWR);
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.write(attr.ino, 0, b"observed").await }
        })
        .expect("seed contents");
        let before = vfs.write_path_observability_snapshot().winfsp_callbacks;

        let mut buf = [0; 16];
        let n = ctx
            .rt
            .block_on(AsyncFileSystemContext::read_async(
                &ctx, &handle, &mut buf, 0,
            ))
            .expect("read_async");

        assert_eq!(n, 8);
        assert_eq!(handle.read_callback_snapshot(), (1, 8));
        let bridge = vfs.runtime_stats_snapshot().bridge.counters;
        assert_eq!(bridge["winfsp_read_admitted"].value, 1);
        assert_eq!(bridge["winfsp_read_returns"].value, 1);
        assert_eq!(bridge["winfsp_read_return_bytes"].value, 8);
        assert_eq!(bridge["winfsp_read_return_errors"].value, 0);
        let after = vfs.write_path_observability_snapshot().winfsp_callbacks;
        assert_eq!(after.read - before.read, 1);
        assert_eq!(after.read_bytes - before.read_bytes, 8);
        assert_eq!(
            after.os_cache_miss_read_callbacks - before.os_cache_miss_read_callbacks,
            1,
            "handles that keep the OS cache count callback reads as cache misses"
        );

        let read_eof = || {
            let mut buffer = [0; 8];
            ctx.rt.block_on(AsyncFileSystemContext::read_async(
                &ctx,
                &handle,
                &mut buffer,
                8,
            ))
        };
        assert_eq!(read_eof().expect("EOF"), 0);
        ctx.async_callback_tracker.close();
        assert!(read_eof().is_err());
        let bridge = vfs.runtime_stats_snapshot().bridge.counters;
        assert_eq!(bridge["winfsp_read_admitted"].value, 2);
        assert_eq!(bridge["winfsp_read_rejected"].value, 1);
        assert_eq!(bridge["winfsp_read_returns"].value, 2);
        assert_eq!(bridge["winfsp_read_return_bytes"].value, 8);

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(fh).await }
        })
        .expect("release handle");
    }

    #[test]
    fn symlink_reparse_encoding_preserves_utf16le_layout_and_decode() {
        // Decoding normalizes backslashes to slashes, and encoding replaces
        // invalid UTF-8 with U+FFFD. Identity is expected only without either;
        // `decoded` records the intentional lossy result for the other fixtures.
        for (target, expected, decoded) in [
            (b"".as_slice(), b"".as_slice(), b"".as_slice()),
            (b"/a/b", b"\\\0a\0\\\0b\0".as_slice(), b"/a/b"),
            (
                "\u{1f600}/\u{0457}".as_bytes(),
                b"\x3d\xd8\x00\xde\\\0\x57\x04".as_slice(),
                "\u{1f600}/\u{0457}".as_bytes(),
            ),
            (b"a\\b", b"a\0\\\0b\0".as_slice(), b"a/b"),
            (b"\xff", b"\xfd\xff".as_slice(), "\u{fffd}".as_bytes()),
        ] {
            let encoded = encode_symlink_reparse(target).expect("small target should encode");
            let name_len = u16::try_from(expected.len()).expect("small fixture");
            assert_eq!(encoded.len(), 20 + 2 * expected.len());
            assert_eq!(&encoded[..4], &[0x0c, 0x00, 0x00, 0xa0]); // symlink tag
            assert_eq!(&encoded[4..6], &(12 + 2 * name_len).to_le_bytes());
            assert_eq!(&encoded[6..10], &[0; 4]); // reserved and substitute offset
            assert_eq!(&encoded[10..12], &name_len.to_le_bytes());
            assert_eq!(&encoded[12..14], &name_len.to_le_bytes()); // print offset
            assert_eq!(&encoded[14..16], &name_len.to_le_bytes());
            assert_eq!(&encoded[16..20], &[1, 0, 0, 0]); // relative flag
            assert_eq!(&encoded[20..20 + expected.len()], expected);
            assert_eq!(&encoded[20 + expected.len()..], expected);
            assert_eq!(
                super::decode_symlink_reparse(&encoded),
                Some(decoded.to_vec())
            );
        }
    }

    #[test]
    fn symlink_reparse_encoding_accepts_native_limit_and_rejects_first_oversized_target() {
        let largest_target = vec![b'a'; 4091];
        let encoded = encode_symlink_reparse(&largest_target).expect("largest target should fit");
        assert_eq!(
            encoded.len(),
            super::MAXIMUM_REPARSE_DATA_BUFFER_SIZE as usize
        );

        let first_oversized_target = vec![b'a'; 4092];
        assert_eq!(
            encode_symlink_reparse(&first_oversized_target),
            Err(super::STATUS_IO_REPARSE_DATA_INVALID)
        );

        // This used to overflow ReparseDataLength before allocating the output,
        // then panic while writing through the truncated allocation length.
        let formerly_panicking_target = vec![b'a'; 16_381];
        assert_eq!(
            encode_symlink_reparse(&formerly_panicking_target),
            Err(super::STATUS_IO_REPARSE_DATA_INVALID)
        );
    }

    #[test]
    fn symlink_reparse_encoding_sizes_unicode_as_utf16_units() {
        // 2,045 supplementary characters occupy 4,090 UTF-16 units, followed
        // by one BMP character for the maximum accepted 4,091 units.
        let largest_unicode_target = format!("{}x", "😀".repeat(2045));
        let encoded = encode_symlink_reparse(largest_unicode_target.as_bytes())
            .expect("maximum UTF-16-sized target should fit");
        assert_eq!(
            encoded.len(),
            super::MAXIMUM_REPARSE_DATA_BUFFER_SIZE as usize
        );

        let oversized_unicode_target = "😀".repeat(2046);
        assert_eq!(
            encode_symlink_reparse(oversized_unicode_target.as_bytes()),
            Err(super::STATUS_IO_REPARSE_DATA_INVALID)
        );
    }

    #[test]
    fn get_security_by_name_reports_attributes_when_resolver_skips_symlink() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("symlink-security-attributes");
        vfs.symlink(ROOT_INO, b"dangling", b"missing", 0, 0)
            .expect("create dangling symlink");
        let name = U16CString::from_str("\\dangling").expect("u16 path");
        let security = <StudioFsContext as FileSystemContext>::get_security_by_name(
            &ctx,
            name.as_ucstr(),
            None,
            |_| None,
        )
        .expect("query symlink itself");
        assert!(
            !security.reparse,
            "attributes must not be returned as a reparse index"
        );
        assert_ne!(security.attributes & super::FILE_ATTRIBUTE_REPARSE_POINT, 0);
        assert!(security.sz_security_descriptor > 0);
    }

    #[test]
    fn get_security_by_name_returns_resolver_result_without_lookup() {
        let (_tmp, _vfs, ctx, _queue) = make_test_context("resolver-security-passthrough");
        let missing = U16CString::from_str("\\missing\\child").expect("u16 path");
        let security = <StudioFsContext as FileSystemContext>::get_security_by_name(
            &ctx,
            missing.as_ucstr(),
            None,
            |_| {
                Some(winfsp::filesystem::FileSecurity {
                    reparse: true,
                    sz_security_descriptor: 0,
                    attributes: 7,
                })
            },
        )
        .expect("resolver result must bypass namespace lookup");
        assert!(security.reparse);
        assert_eq!(security.attributes, 7);
        assert_eq!(security.sz_security_descriptor, 0);
    }

    #[test]
    fn cleanup_delete_removes_dangling_symlink() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("dangling-symlink-delete");
        let link = vfs
            .symlink(ROOT_INO, b"dangling", b"missing", 0, 0)
            .expect("create dangling symlink");
        let handle = StudioFileHandle::new(link.ino, false, 0, OpenFlags::RDWR);
        let file_name = U16CString::from_str(r"\dangling").expect("u16 path");

        <StudioFsContext as FileSystemContext>::set_delete(
            &ctx,
            &handle,
            file_name.as_ucstr(),
            true,
        )
        .expect("delete precheck");
        <StudioFsContext as FileSystemContext>::cleanup(
            &ctx,
            &handle,
            Some(file_name.as_ucstr()),
            0x01,
        );

        assert!(vfs.meta().lookup(ROOT_INO, b"dangling").is_err());
    }

    #[test]
    fn get_reparse_point_callbacks_reject_non_symlink_handles() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("non-symlink-reparse");
        let file = vfs
            .create(ROOT_INO, b"ordinary", 0, 0, 0o644)
            .expect("create");
        let dir = vfs
            .mkdir(ROOT_INO, b"directory", 0, 0, 0o755)
            .expect("mkdir");
        for (attr, name, is_dir) in [(file, "\\ordinary", false), (dir, "\\directory", true)] {
            let file_name = U16CString::from_str(name).expect("u16 path");
            let handle = StudioFileHandle::new(attr.ino, is_dir, 0, OpenFlags::RDONLY);
            let mut buffer = [0xa5; 32];
            let error = <StudioFsContext as FileSystemContext>::get_reparse_point(
                &ctx,
                &handle,
                file_name.as_ucstr(),
                &mut buffer,
            )
            .expect_err("ordinary inode is not a reparse point");
            assert_eq!(error.to_ntstatus(), super::STATUS_NOT_A_REPARSE_POINT.0);
            assert_eq!(buffer, [0xa5; 32]);
            let error = <StudioFsContext as FileSystemContext>::get_reparse_point_by_name(
                &ctx,
                file_name.as_ucstr(),
                is_dir,
                &mut buffer,
            )
            .expect_err("ordinary path is not a reparse point");
            assert_eq!(error.to_ntstatus(), super::STATUS_NOT_A_REPARSE_POINT.0);
            assert_eq!(buffer, [0xa5; 32]);
        }
    }

    #[test]
    fn get_reparse_point_callbacks_reject_native_limit_target_in_service_buffer() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("service-symlink-reparse-buffer");
        let target = vec![b'a'; 4091];
        let attr = vfs
            .symlink(ROOT_INO, b"service-link", &target, 0, 0)
            .expect("symlink");
        let file_name = U16CString::from_str(r"\service-link").expect("u16 path");
        let handle = StudioFileHandle::new(attr.ino, false, 0, OpenFlags::RDONLY);
        let mut buffer = vec![0xa5; winfsp::constants::FSP_FSCTL_TRANSACT_RSP_BUFFER_SIZEMAX];
        assert!(
            buffer.len()
                < encode_symlink_reparse(&target)
                    .expect("native limit fits")
                    .len()
        );
        for by_name in [true, false] {
            let result = if by_name {
                <StudioFsContext as FileSystemContext>::get_reparse_point_by_name(
                    &ctx,
                    file_name.as_ucstr(),
                    false,
                    &mut buffer,
                )
            } else {
                <StudioFsContext as FileSystemContext>::get_reparse_point(
                    &ctx,
                    &handle,
                    file_name.as_ucstr(),
                    &mut buffer,
                )
            };
            assert_eq!(
                result
                    .expect_err("service capacity is smaller")
                    .to_ntstatus(),
                STATUS_BUFFER_TOO_SMALL.0
            );
            assert!(buffer.iter().all(|&byte| byte == 0xa5));
        }
    }

    #[test]
    fn get_reparse_point_callbacks_reject_short_buffers_without_partial_data() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("short-symlink-reparse-buffer");
        let attr = vfs
            .symlink(ROOT_INO, b"short-link", b"/x", 0, 0)
            .expect("create symlink");
        let file_name = U16CString::from_str(r"\short-link").expect("u16 path");
        let handle = StudioFileHandle::new(attr.ino, false, 0, OpenFlags::RDONLY);
        let encoded = encode_symlink_reparse(b"/x").expect("target should encode");

        for buffer_len in [10, encoded.len(), encoded.len() + 8] {
            let mut by_name_buffer = vec![0xa5; buffer_len];
            let by_name = <StudioFsContext as FileSystemContext>::get_reparse_point_by_name(
                &ctx,
                file_name.as_ucstr(),
                false,
                &mut by_name_buffer,
            );

            if buffer_len < encoded.len() {
                assert_eq!(
                    by_name
                        .expect_err("short by-name buffer should fail")
                        .to_ntstatus(),
                    STATUS_BUFFER_TOO_SMALL.0
                );
                assert!(by_name_buffer.iter().all(|&byte| byte == 0xa5));
            } else {
                assert_eq!(
                    by_name.expect("by-name buffer should fit"),
                    encoded.len() as u64
                );
                assert_eq!(&by_name_buffer[..encoded.len()], encoded);
                assert!(
                    by_name_buffer[encoded.len()..]
                        .iter()
                        .all(|&byte| byte == 0xa5)
                );
            }

            let mut by_handle_buffer = vec![0xa5; buffer_len];
            let by_handle = <StudioFsContext as FileSystemContext>::get_reparse_point(
                &ctx,
                &handle,
                file_name.as_ucstr(),
                &mut by_handle_buffer,
            );

            if buffer_len < encoded.len() {
                assert_eq!(
                    by_handle
                        .expect_err("short by-handle buffer should fail")
                        .to_ntstatus(),
                    STATUS_BUFFER_TOO_SMALL.0
                );
                assert!(by_handle_buffer.iter().all(|&byte| byte == 0xa5));
            } else {
                assert_eq!(
                    by_handle.expect("by-handle buffer should fit"),
                    encoded.len() as u64
                );
                assert_eq!(&by_handle_buffer[..encoded.len()], encoded);
                assert!(
                    by_handle_buffer[encoded.len()..]
                        .iter()
                        .all(|&byte| byte == 0xa5)
                );
            }
        }
    }

    #[test]
    fn get_reparse_point_callbacks_reject_targets_over_native_limit() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("oversized-symlink-reparse");
        let target = vec![b'a'; 4092];
        let attr = vfs
            .symlink(ROOT_INO, b"oversized-link", &target, 0, 0)
            .expect("create symlink");
        let file_name = U16CString::from_str(r"\oversized-link").expect("u16 path");
        let mut buffer = vec![0u8; super::MAXIMUM_REPARSE_DATA_BUFFER_SIZE as usize];
        let expected_status = super::STATUS_IO_REPARSE_DATA_INVALID.0;

        buffer.fill(0xa5);
        let by_name = <StudioFsContext as FileSystemContext>::get_reparse_point_by_name(
            &ctx,
            file_name.as_ucstr(),
            false,
            &mut buffer,
        )
        .expect_err("by-name callback must reject oversized target");
        assert_eq!(by_name.to_ntstatus(), expected_status);
        assert!(buffer.iter().all(|&byte| byte == 0xa5));

        let handle = StudioFileHandle::new(attr.ino, false, 0, OpenFlags::RDONLY);
        buffer.fill(0xa5);
        let by_handle = <StudioFsContext as FileSystemContext>::get_reparse_point(
            &ctx,
            &handle,
            file_name.as_ucstr(),
            &mut buffer,
        )
        .expect_err("by-handle callback must reject oversized target");
        assert_eq!(by_handle.to_ntstatus(), expected_status);
        assert!(buffer.iter().all(|&byte| byte == 0xa5));
    }

    #[test]
    fn resolve_create_callback_kind_prefers_decoded_reparse_target() {
        let encoded = encode_symlink_reparse(b"/target/path").expect("small target should encode");
        assert_eq!(
            resolve_create_callback_kind(FILE_DIRECTORY_FILE_OPTION, Some(&encoded), true),
            CreateCallbackKind::Symlink(b"/target/path".to_vec())
        );
    }

    #[test]
    fn resolve_create_callback_kind_falls_back_to_directory_or_file() {
        assert_eq!(
            resolve_create_callback_kind(FILE_DIRECTORY_FILE_OPTION, None, false),
            CreateCallbackKind::Directory
        );
        assert_eq!(
            resolve_create_callback_kind(0, None, false),
            CreateCallbackKind::RegularFile
        );
        assert_eq!(
            resolve_create_callback_kind(0, Some(&[1, 2, 3]), true),
            CreateCallbackKind::RegularFile,
            "invalid reparse payload should fall back to regular file creation"
        );
    }

    #[test]
    fn resolve_file_size_callback_action_distinguishes_allocation_only_requests() {
        assert_eq!(
            resolve_file_size_callback_action(123, true),
            FileSizeCallbackAction::KeepLogicalSize
        );
        assert_eq!(
            resolve_file_size_callback_action(0, true),
            FileSizeCallbackAction::SetLogicalSize(0)
        );
        assert_eq!(
            resolve_file_size_callback_action(456, false),
            FileSizeCallbackAction::SetLogicalSize(456)
        );
    }

    #[test]
    fn build_basic_info_setattr_args_ignores_invalid_windows_attributes() {
        let ignored_zero = build_basic_info_setattr_args(0, 0, 0, 0);
        assert_eq!(ignored_zero.win_attrs, None);
        assert!(matches!(ignored_zero.atime, TimeSpec::Omit));
        assert!(matches!(ignored_zero.mtime, TimeSpec::Omit));
        assert!(matches!(ignored_zero.crtime, TimeSpec::Omit));

        let ignored_invalid = build_basic_info_setattr_args(u32::MAX, 0, 0, 0);
        assert_eq!(ignored_invalid.win_attrs, None);

        let populated = build_basic_info_setattr_args(0x20, 1, 2, 3);
        assert_eq!(populated.win_attrs, Some(0x20));
        assert!(matches!(populated.crtime, TimeSpec::Set(_)));
        assert!(matches!(populated.atime, TimeSpec::Set(_)));
        assert!(matches!(populated.mtime, TimeSpec::Set(_)));
    }

    #[test]
    fn vfs_error_maps_to_expected_ntstatus() {
        let not_found = VfsError::Meta(MetaError::EntryNotFound {
            parent: 1,
            name: "missing".into(),
        });
        let status = vfs_to_winfsp_err(not_found).to_ntstatus();
        assert_eq!(status, STATUS_OBJECT_NAME_NOT_FOUND.0);

        let invalid = VfsError::InvalidName("bad".into());
        let status = vfs_to_winfsp_err(invalid).to_ntstatus();
        assert_eq!(status, STATUS_INVALID_PARAMETER.0);

        let too_long = VfsError::NameTooLong(256);
        let status = vfs_to_winfsp_err(too_long).to_ntstatus();
        assert_eq!(status, STATUS_OBJECT_NAME_INVALID.0);

        let xattr_too_big = VfsError::Meta(MetaError::XattrValueTooLarge {
            actual: 17,
            limit: 16,
        });
        let status = vfs_to_winfsp_err(xattr_too_big).to_ntstatus();
        assert_eq!(status, STATUS_EA_TOO_LARGE.0);

        let denied = VfsError::Meta(MetaError::AccessDenied {
            ino: 7,
            principal: "user".into(),
            required: studiofs_meta::AccessLevel::ReadWrite,
            actual: studiofs_meta::AccessLevel::ReadOnly,
        });
        let status = vfs_to_winfsp_err(denied).to_ntstatus();
        assert_eq!(status, STATUS_ACCESS_DENIED.0);

        let fragmented = VfsError::Meta(MetaError::NonContiguousRegularFileGraph {
            ino: 7,
            block_index: 3,
        });
        let status = vfs_to_winfsp_err(fragmented).to_ntstatus();
        assert_eq!(status, STATUS_DATA_ERROR.0);

        let exhausted = VfsError::Fetch(studiofs_vfs::fetch::FetchError::Exhausted {
            attempts: 3,
            source: studiofs_data::store::DataError::Storage("timeout".into()),
        });
        let status = vfs_to_winfsp_err(exhausted).to_ntstatus();
        assert_eq!(status, STATUS_IO_TIMEOUT.0);

        let repair = VfsError::Meta(MetaError::RepairRequired("repair".into()));
        let status = vfs_to_winfsp_err(repair).to_ntstatus();
        assert_eq!(status, STATUS_DISK_CORRUPT_ERROR.0);

        let unavailable = VfsError::Meta(MetaError::RemoteUnavailable("offline".into()));
        let status = vfs_to_winfsp_err(unavailable).to_ntstatus();
        assert_eq!(status, STATUS_BAD_NETWORK_PATH.0);

        let timeout = VfsError::Meta(MetaError::Timeout("timeout".into()));
        let status = vfs_to_winfsp_err(timeout).to_ntstatus();
        assert_eq!(status, STATUS_IO_TIMEOUT.0);

        let unsupported = VfsError::OperationNotSupported;
        assert_eq!(
            vfs_to_winfsp_err(unsupported).to_ntstatus(),
            super::STATUS_NOT_SUPPORTED.0
        );

        let io_unsupported = VfsError::Io(std::io::Error::from(std::io::ErrorKind::Unsupported));
        assert_eq!(
            vfs_to_winfsp_err(io_unsupported).to_ntstatus(),
            super::STATUS_UNSUCCESSFUL.0
        );
    }

    #[test]
    fn oversized_byos_inventory_maps_to_native_error() {
        let err = VfsError::Io(std::io::ErrorKind::FileTooLarge.into());
        assert_eq!(
            vfs_to_winfsp_err(err).to_ntstatus(),
            super::STATUS_FILE_TOO_LARGE.0
        );
    }

    #[test]
    fn read_only_filesystem_maps_to_native_error() {
        let err = VfsError::Io(std::io::ErrorKind::ReadOnlyFilesystem.into());
        assert_eq!(
            vfs_to_winfsp_err(err).to_ntstatus(),
            super::STATUS_MEDIA_WRITE_PROTECTED.0
        );
    }

    #[test]
    fn io_permission_denied_maps_to_access_denied() {
        let err = VfsError::Io(std::io::Error::from(std::io::ErrorKind::PermissionDenied));
        let status = vfs_to_winfsp_err(err).to_ntstatus();
        assert_eq!(status, STATUS_ACCESS_DENIED.0);
    }

    #[test]
    fn storage_full_errors_map_to_disk_full() {
        let storage_full = VfsError::Io(std::io::Error::from(std::io::ErrorKind::StorageFull));
        let raw_disk_full = VfsError::Io(std::io::Error::from_raw_os_error(112));
        let raw_handle_disk_full = VfsError::Io(std::io::Error::from_raw_os_error(39));

        for error in [storage_full, raw_disk_full, raw_handle_disk_full] {
            assert_eq!(vfs_to_winfsp_err(error).to_ntstatus(), STATUS_DISK_FULL.0);
        }
    }

    #[test]
    fn storage_full_mapping_keeps_memory_and_generic_io_errors_distinct() {
        let out_of_memory = VfsError::Io(std::io::Error::from(std::io::ErrorKind::OutOfMemory));
        let generic_io = VfsError::Io(std::io::Error::other("unclassified I/O failure"));

        assert_eq!(
            vfs_to_winfsp_err(out_of_memory).to_ntstatus(),
            super::STATUS_UNSUCCESSFUL.0
        );
        assert_eq!(
            vfs_to_winfsp_err(generic_io).to_ntstatus(),
            super::STATUS_UNSUCCESSFUL.0
        );

        let transit_budget =
            VfsError::Fetch(studiofs_vfs::fetch::FetchError::TransitBudgetTooSmall {
                required_bytes: 8,
                budget_bytes: 4,
            });
        assert_eq!(
            vfs_to_winfsp_err(transit_budget).to_ntstatus(),
            super::STATUS_INSUFFICIENT_RESOURCES.0
        );
    }

    #[test]
    fn metadata_persistence_degradation_maps_to_io_device_error() {
        let error = VfsError::MetadataPersistenceDegraded;

        assert_eq!(
            vfs_to_winfsp_err(error).to_ntstatus(),
            STATUS_IO_DEVICE_ERROR.0
        );
    }

    #[test]
    fn attr_to_file_info_keeps_winfsp_specific_allocation_and_reparse_behavior() {
        let mut file = InodeAttr::new_file(21, ROOT_INO, 1000, 1000, 0o644);
        file.size = 4097;
        file.nlink = 0;
        file.mtime = 123;
        file.ctime = 456;
        let file_info = attr_to_file_info(&file);
        assert_eq!(
            file_info.allocation_size,
            u64::from(crate::DEFAULT_ALLOCATION_UNIT_SIZE)
        );
        assert_eq!(file_info.hard_links, 1);
        assert_eq!(file_info.index_number, 21);
        assert_eq!(file_info.last_write_time, unix_nanos_to_filetime(123));
        assert_eq!(file_info.change_time, unix_nanos_to_filetime(456));

        let mut dir = InodeAttr::new_dir(22, ROOT_INO, 1000, 1000, 0o755);
        dir.size = 0;
        let dir_info = attr_to_file_info(&dir);
        assert_eq!(dir_info.allocation_size, 4096);

        let symlink = InodeAttr::new_symlink(23, ROOT_INO, 1000, 1000, 33);
        let symlink_info = attr_to_file_info(&symlink);
        assert_eq!(symlink_info.reparse_tag, super::IO_REPARSE_TAG_SYMLINK);
        assert_eq!(symlink_info.allocation_size, 4096);
    }

    #[test]
    fn regular_file_allocation_size_saturates_on_overflow() {
        assert_eq!(winfsp_regular_file_allocation_size(u64::MAX), u64::MAX);
        assert_eq!(winfsp_regular_file_allocation_size(u64::MAX - 1), u64::MAX);
    }

    #[test]
    fn attr_to_file_info_changes_regular_file_identity_for_committed_content_epoch() {
        let mut file = InodeAttr::new_file(21, ROOT_INO, 1000, 1000, 0o644);
        assert_eq!(attr_to_file_info(&file).index_number, file.ino);

        file.committed_content_epoch = 1;
        let epoch_one_index = attr_to_file_info(&file).index_number;
        file.committed_content_epoch = 2;
        let epoch_two_index = attr_to_file_info(&file).index_number;

        assert_ne!(
            epoch_one_index, file.ino,
            "published content epoch should contribute to WinFSP file identity"
        );
        assert_ne!(
            epoch_two_index, epoch_one_index,
            "different published content epochs must not reuse the same cache-manager identity"
        );

        let mut dir = InodeAttr::new_dir(22, ROOT_INO, 1000, 1000, 0o755);
        dir.committed_content_epoch = 2;
        assert_eq!(
            attr_to_file_info(&dir).index_number,
            dir.ino,
            "directory identity should stay tied to namespace inode only"
        );
    }

    #[test]
    fn attr_to_file_info_keeps_committed_regular_file_identity_in_ntfs_record_range() {
        let mut file = InodeAttr::new_file(21, ROOT_INO, 1000, 1000, 0o644);
        file.committed_content_epoch = 1;

        let index_number = attr_to_file_info(&file).index_number;

        assert_eq!(
            index_number & 0xFFFF_0000_0000_0000,
            0,
            "published regular file identity should not use NTFS sequence-number bits"
        );
    }

    #[test]
    fn attr_to_file_info_clears_directory_bit_for_regular_files() {
        let mut file = InodeAttr::new_file(24, ROOT_INO, 1000, 1000, 0o644);
        file.win_attrs = 0x10 | 0x20;

        let file_info = attr_to_file_info(&file);

        assert_eq!(
            file_info.file_attributes & 0x10,
            0,
            "regular files must not be surfaced to Windows as directories"
        );
        assert_ne!(
            file_info.file_attributes & 0x20,
            0,
            "regular files should retain non-kind Win32 attributes"
        );
    }

    #[test]
    fn attr_to_file_info_clears_directory_bit_for_symlinks() {
        let mut symlink = InodeAttr::new_symlink(25, ROOT_INO, 1000, 1000, 9);
        symlink.win_attrs = 0x10 | 0x20;

        let file_info = attr_to_file_info(&symlink);

        assert_eq!(
            file_info.file_attributes & 0x10,
            0,
            "symlinks must not leak the directory bit from stored win_attrs"
        );
        assert_ne!(
            file_info.file_attributes & super::FILE_ATTRIBUTE_REPARSE_POINT,
            0,
            "symlinks must keep the reparse bit"
        );
    }

    #[test]
    fn cleanup_delete_race_directory_is_idempotent() {
        let file_delete = VfsError::Meta(MetaError::IsADirectory(42));
        assert!(is_benign_cleanup_delete_error(&file_delete, false));
        assert!(!is_benign_cleanup_delete_error(&file_delete, true));

        let dir_delete = VfsError::Meta(MetaError::NotADirectory(42));
        assert!(is_benign_cleanup_delete_error(&dir_delete, true));
        assert!(!is_benign_cleanup_delete_error(&dir_delete, false));
    }

    #[test]
    fn set_delete_heals_dangling_children_in_legacy_directory_precheck() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("legacy_dir_set_delete");
        let dir = vfs
            .mkdir(ROOT_INO, b"disk-test.dat", 0, 0, 0o755)
            .expect("mkdir legacy dir");
        let child = vfs
            .create(dir.ino, b"disk-test.dat", 0, 0, 0o644)
            .expect("create dangling child");
        vfs.meta()
            .remove_attr(child.ino)
            .expect("remove child attr to simulate legacy ghost entry");

        let handle = StudioFileHandle::new(dir.ino, true, 0, OpenFlags::RDWR);
        let file_name = U16CString::from_str(r"\disk-test.dat").expect("u16 path");

        let result = <StudioFsContext as FileSystemContext>::set_delete(
            &ctx,
            &handle,
            file_name.as_ucstr(),
            true,
        );

        assert!(
            result.is_ok(),
            "directory delete precheck should heal orphan children before reporting non-empty"
        );
        assert!(
            vfs.readdir(dir.ino).expect("readdir after heal").is_empty(),
            "legacy ghost child should be removed during delete precheck healing"
        );
    }

    #[test]
    fn byos_retry_ordinary_and_retired() {
        use studiofs_vfs::ProjectedChange::*;
        let (_tmp, v, c, q) = make_test_context("byos-overflow");
        let p = v.mkdir(ROOT_INO, b"shared", 0, 0, 0o755).unwrap().ino;
        let a = WinfspKernelInvalidator::new(q.clone());

        let old = v.external_tree_for_test(p, 9000, Removed);
        let new = v.external_tree_for_test(p, 1, Added);
        let replacement = new.root;
        a.inval_projected_directory(p, b"media", old);
        for n in 0..8192 {
            q.push_deleted_path(100_000 + n, format!(r"\old{n}"), FileType::RegularFile);
        }
        q.push(p);
        let rejected = c.should_notify().unwrap();
        assert_eq!(rejected.len(), 8192);
        a.inval_projected_directory(p, b"media", new);
        drop(rejected);
        let mut removed = BTreeSet::new();
        let mut ordinary = BTreeSet::new();
        let mut added = 0;
        let mut rejected_middle = false;
        for tick in 0..55 {
            if (1..=3).contains(&tick) {
                q.extend(300_000..308_194);
            }
            if let Some(mut b) = c.should_notify() {
                assert!(b.len() <= 8192);
                if tick == 9 {
                    rejected_middle = true;
                    drop(b);
                    continue;
                }
                let mut count = 0;
                for e in b.iter() {
                    if e.path.starts_with(r"\old") {
                        assert_eq!(e.info.action, 2);
                        assert!(ordinary.insert(e.path.clone()));
                    } else if e.path.starts_with(r"\shared\media") {
                        count += 1;
                        if e.ino == replacement {
                            assert_eq!(removed.len(), 9005);
                            assert_eq!(e.info.action, 1);
                            added += 1;
                        } else if added == 0 {
                            assert_eq!(e.info.action, 2);
                            assert!(removed.insert(e.path.clone()));
                        } else {
                            assert_eq!(e.info.action, 3);
                        }
                    }
                }
                assert!(count <= 256);
                b.mark_published();
            }
            if q.is_empty() {
                break;
            }
        }
        assert!(rejected_middle);
        assert_eq!((ordinary.len(), removed.len(), added), (8192, 9005, 1));
        for i in 0..9000 {
            assert!(removed.contains(&format!(r"\shared\media\day1\d{}\f{i}", i / 4096)));
        }
        assert!(q.is_empty() && !a.invalidation_recovery_pending());
        assert!(q.pending_delivery_age_ms().is_none());
    }

    #[test]
    fn byos_refresh_progress() {
        let (_tmp, v, c, q) = make_test_context("byos-progress");
        let a = WinfspKernelInvalidator::new(q.clone());
        let tree = v.external_tree_for_test(ROOT_INO, 600, studiofs_vfs::ProjectedChange::Modified);
        q.extend(10_000..18_193);
        assert!(a.invalidation_recovery_pending());
        let mut seen = BTreeSet::new();
        for _ in 0..12 {
            a.inval_projected_directory(ROOT_INO, b"media", tree.clone());
            let mut b = c.should_notify().unwrap();
            assert_eq!(b[0].info.action, 3);
            for e in b.iter() {
                seen.insert(e.path.clone());
            }
            b.mark_published();
        }
        let during = seen.len();
        assert!(!a.invalidation_recovery_pending());
        let mut extra = 0;
        while let Some(mut b) = c.should_notify() {
            extra += 1;
            assert!(extra <= 3);
            for e in b.iter() {
                seen.insert(e.path.clone());
            }
            b.mark_published();
        }

        assert!(!a.invalidation_recovery_pending());
        assert_eq!(seen.len(), 604);
        assert_eq!(during, 604, "refresh starved tail despite accepted pages");
    }

    #[test]
    fn byos_unrelated_inodes_and_paths_pass_a_large_sweep() {
        let (_tmp, v, c, q) = make_test_context("byos-ordinary-progress");
        let ordinary: Vec<_> = (0..100)
            .map(|i| {
                v.create(ROOT_INO, format!("clip{i}").as_bytes(), 0, 0, 0o644)
                    .unwrap()
                    .ino
            })
            .collect();
        let tree =
            v.external_tree_for_test(ROOT_INO, 65_518, studiofs_vfs::ProjectedChange::Removed);
        let a = WinfspKernelInvalidator::new(q.clone());
        a.inval_projected_directory(ROOT_INO, b"media", tree);
        c.should_notify().unwrap().mark_published();
        let dir = v.mkdir(ROOT_INO, b"MEDIA", 0, 0, 0o755).unwrap().ino;
        let child = v.create(dir, b"new", 0, 0, 0o644).unwrap().ino;
        q.push(dir);
        q.push(child);
        for _ in 0..200 {
            q.extend(ordinary.iter().copied());
            q.push_deleted_path(0, r"\media-old".into(), FileType::RegularFile);
            let mut batch = c.should_notify().unwrap();
            assert_eq!(
                batch.iter().filter(|n| ordinary.contains(&n.ino)).count(),
                100
            );
            assert!(batch.iter().any(|n| n.path == r"\media-old"));
            assert!(!batch.iter().any(|n| n.ino == dir || n.ino == child));
            batch.mark_published();
        }
        let mut replacement = Vec::new();
        for _ in 0..60 {
            let Some(mut batch) = c.should_notify() else {
                break;
            };
            replacement.extend(
                batch
                    .iter()
                    .filter(|n| n.ino == dir || n.ino == child)
                    .map(|n| n.ino),
            );
            batch.mark_published();
        }
        assert_eq!(replacement, [dir, child]);
        assert_eq!(q.delivery_snapshot().failed_notifications, 0);
        assert!(!a.invalidation_recovery_pending());
        assert!(q.is_empty());
    }

    #[test]
    fn byos_alternating_refresh_keeps_up_with_ordinary_inodes() {
        let (_tmp, v, c, q) = make_test_context("byos-alternating");
        let ordinary = v.create(ROOT_INO, b"clip", 0, 0, 0o644).unwrap().ino;
        let tree = v.external_tree_for_test(ROOT_INO, 600, studiofs_vfs::ProjectedChange::Modified);
        let a = WinfspKernelInvalidator::new(q.clone());
        for _ in 0..300 {
            q.push(ordinary);
            a.inval_projected_directory(ROOT_INO, b"media", tree.clone());
            let mut batch = c.should_notify().unwrap();
            assert_eq!(batch.iter().filter(|n| n.ino == ordinary).count(), 1);
            batch.mark_published();
        }
        for _ in 0..3 {
            let Some(mut batch) = c.should_notify() else {
                break;
            };
            batch.mark_published();
        }
        assert!(q.is_empty());
        assert_eq!(q.delivery_snapshot().failed_notifications, 0);
    }

    #[test]
    fn byos_declined_sweep_keeps_distinct_unicode_parents_independent() {
        for (parent, sibling) in [("café", "cafe\u{301}"), ("cafe\u{301}", "café")] {
            let (_tmp, v, c, q) = make_test_context("byos-unicode-parents");
            let mkdir = |p, name: &str| v.mkdir(p, name.as_bytes(), 0, 0, 0o755).unwrap().ino;
            let owner = mkdir(ROOT_INO, parent);
            let other = mkdir(ROOT_INO, sibling);
            assert_ne!(owner, other);
            let resolver = v.namespace_resolver(studiofs_vfs::NamespacePathStyle::Windows);
            for (ino, name) in [(owner, parent), (other, sibling)] {
                let path = format!("\\{name}");
                assert_eq!(
                    resolver.projected_parent_path(ino).unwrap(),
                    Some(path.clone())
                );
                assert_eq!(resolver.resolve_path(&path).unwrap().ino, ino);
            }
            let a = WinfspKernelInvalidator::new(q.clone());
            let tree = v.external_tree_for_test(owner, 600, studiofs_vfs::ProjectedChange::Removed);
            a.inval_projected_directory(owner, "média".as_bytes(), tree);
            let declined = c.should_notify().unwrap();
            let replacement = mkdir(owner, "ME\u{301}DIA");
            let child = mkdir(replacement, "new");
            let independent = mkdir(other, "média");
            let nested = mkdir(independent, "child");
            q.extend([replacement, child, independent, nested]);
            drop(declined);
            for page in 0..3 {
                let mut batch = c.should_notify().unwrap();
                let ordinary: Vec<_> = batch
                    .iter()
                    .filter_map(|n| {
                        [replacement, child, independent, nested]
                            .contains(&n.ino)
                            .then_some(n.ino)
                    })
                    .collect();
                match page {
                    0 => assert_eq!(ordinary, [independent, nested]),
                    1 => assert!(ordinary.is_empty()),
                    _ => assert_eq!(ordinary, [replacement, child]),
                }
                batch.mark_published();
            }
            assert!(q.is_empty());
            assert_eq!(q.delivery_snapshot().failed_notifications, 0);
        }
    }

    #[test]
    fn byos_declined_subtree_holds_replacement_but_allows_unrelated_traffic() {
        let (_tmp, v, c, q) = make_test_context("byos-retry-descendant");
        let tree = v.external_tree_for_test(ROOT_INO, 600, studiofs_vfs::ProjectedChange::Removed);
        let a = WinfspKernelInvalidator::new(q.clone());
        a.inval_projected_directory(ROOT_INO, b"media", tree);
        let first = c.should_notify().unwrap();
        let dir = v.mkdir(ROOT_INO, b"media", 0, 0, 0o755).unwrap().ino;
        let child = v.create(dir, b"clip", 0, 0, 0o644).unwrap().ino;
        let ordinary = v.create(ROOT_INO, b"other", 0, 0, 0o644).unwrap().ino;
        q.extend([dir, child]);
        a.inval_projected_directory(
            ROOT_INO,
            b"elsewhere",
            v.external_tree_for_test(ROOT_INO, 0, studiofs_vfs::ProjectedChange::Added),
        );
        q.push(ordinary);
        drop(first);
        let mut removals = 0;
        let mut tracked = Vec::new();
        for tick in 0..3 {
            drop(c.should_notify().unwrap());
            let mut batch = c.should_notify().unwrap();
            assert_eq!(batch.iter().any(|n| n.ino == ordinary), tick == 0);
            for n in batch.iter() {
                if n.info.action == 2 {
                    removals += 1;
                }
                if n.ino == dir || n.ino == child {
                    assert_eq!(removals, 603);
                    tracked.push(n.ino);
                }
            }
            batch.mark_published();
        }
        assert_eq!(tracked, [dir, child]);
        let mut added = c.should_notify().unwrap();
        assert!(
            added
                .iter()
                .any(|n| n.path == r"\elsewhere" && n.info.action == 1)
        );
        added.mark_published();
        drop(added);
        assert!(q.is_empty());
    }

    #[test]
    fn byos_ordinary_retry_order() {
        for mixed in [false, true] {
            let (_tmp, v, c, q) = make_test_context("byos-order");
            let old = v.create(ROOT_INO, b"same", 0, 0, 0o644).unwrap().ino;
            v.unlink(ROOT_INO, b"same").unwrap();
            let new = v.create(ROOT_INO, b"same", 0, 0, 0o644).unwrap().ino;
            assert_ne!(old, new);
            q.push_deleted_path(old, r"\same".into(), FileType::RegularFile);
            q.extend(100_000..107_935);
            q.push(new);
            if mixed {
                WinfspKernelInvalidator::new(q.clone()).inval_projected_directory(
                    ROOT_INO,
                    b"media",
                    v.external_tree_for_test(ROOT_INO, 0, studiofs_vfs::ProjectedChange::Added),
                );
            }
            let declined = c.should_notify().unwrap();
            assert_eq!(declined[0].path, r"\same");
            assert_eq!(declined[0].info.action, 2);
            drop(declined);
            let mut actions = Vec::new();
            for _ in 0..3 {
                if let Some(mut b) = c.should_notify() {
                    actions.extend(
                        b.iter()
                            .filter(|e| e.path == r"\same")
                            .map(|e| (e.ino, e.info.action)),
                    );
                    b.mark_published();
                }
            }

            assert!(q.is_empty());
            assert_eq!(actions, [(old, 2), (new, 3)], "mixed={mixed}");
        }
    }

    #[test]
    fn byos_slot_reused_by_tracked_directory() {
        let (_tmp, v, c, q) = make_test_context("byos-reuse");
        let t = v.external_tree_for_test(ROOT_INO, 0, studiofs_vfs::ProjectedChange::Removed);
        let old = t.root;
        WinfspKernelInvalidator::new(q.clone()).inval_projected_directory(ROOT_INO, b"media", t);
        let b = c.should_notify().unwrap();
        let new = v.mkdir(ROOT_INO, b"media", 0, 0, 0o755).unwrap().ino;
        q.push(new);
        drop(b);
        let mut retry = c.should_notify().unwrap();
        let actions: Vec<_> = retry
            .iter()
            .filter(|e| e.path == r"\media")
            .map(|e| (e.ino, e.info.action))
            .collect();
        retry.mark_published();
        assert_eq!(actions, [(old, 2), (new, 3)]);
    }

    #[test]
    fn byos_notify_preserves_virtual_directory_path_and_parent() {
        use studiofs_vfs::ProjectedChange::{Added, Modified, Removed};
        for (change, action) in [
            (Added, super::invalidation::FILE_ACTION_ADDED),
            (Modified, FILE_ACTION_MODIFIED),
            (Removed, FILE_ACTION_REMOVED),
        ] {
            let (_tmp, vfs, ctx, queue) = make_test_context("byos-notify");
            let parent = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap().ino;
            let root = vfs.install_external_fixture_for_test(parent).unwrap();
            let day = vfs.lookup(root, b"day").unwrap().ino;
            let file = vfs.lookup(day, b"clip").unwrap().ino;
            let invalidator = WinfspKernelInvalidator::new(queue);
            invalidator.inval_projected_directory(
                parent,
                b"media",
                vfs.external_notification_for_test(root, change).unwrap(),
            );
            let mut prepared = ctx.should_notify().unwrap();
            assert_eq!(prepared.len(), 4);
            assert_eq!(prepared[0].path, r"\parent");
            assert_eq!(prepared[1].path, r"\parent\media");
            assert_eq!(prepared[1].ino, root);
            assert_eq!(prepared[1].info.action, action);
            assert_eq!(prepared[2].path, r"\parent\media\day");
            assert_eq!(prepared[2].ino, day);
            assert_eq!(prepared[3].path, r"\parent\media\day\clip");
            assert_eq!(prepared[3].ino, file);
            assert_eq!(
                prepared[3].info.filter,
                notify_filter_for_kind(FileType::RegularFile)
            );
            prepared.mark_published();
        }
    }

    #[test]
    fn byos_notification_overflow_retries_retired_paths_before_replacement() {
        use studiofs_vfs::ProjectedChange::{Added, Removed};
        let (_tmp, vfs, ctx, queue) = make_test_context("byos-overflow");
        let root = vfs.install_external_fixture_for_test(ROOT_INO).unwrap();
        let day = vfs.lookup(root, b"day").unwrap().ino;
        let invalidator = WinfspKernelInvalidator::new(queue.clone());
        let notify = |change| {
            invalidator.inval_projected_directory(
                ROOT_INO,
                b"media",
                vfs.external_notification_for_test(root, change).unwrap(),
            )
        };
        let capacity = super::invalidation::WINFSP_INVALIDATION_QUEUE_CAPACITY as u64;
        queue.extend(10_000..=10_000 + capacity);
        assert!(invalidator.invalidation_recovery_pending());
        notify(Removed);
        let rejected = ctx.should_notify().unwrap();
        assert!(
            rejected
                .iter()
                .any(|n| n.ino == day && n.info.action == FILE_ACTION_REMOVED)
        );
        notify(Added);
        drop(rejected);
        let mut retry = ctx.should_notify().unwrap();
        assert!(
            retry
                .iter()
                .any(|n| n.ino == day && n.info.action == FILE_ACTION_REMOVED)
        );
        assert!(
            !retry
                .iter()
                .any(|n| n.info.action == super::invalidation::FILE_ACTION_ADDED)
        );
        retry.mark_published();
        drop(retry);
        let mut added = ctx.should_notify().unwrap();
        assert!(
            added
                .iter()
                .any(|n| n.ino == root && n.info.action == super::invalidation::FILE_ACTION_ADDED)
        );
        added.mark_published();
        drop(added);
        assert!(!invalidator.invalidation_recovery_pending());
    }

    #[test]
    fn byos_deleted_parent_is_benign_but_bad_paths_still_count() {
        let (_tmp, vfs, _ctx, queue) = make_test_context("byos-gone");
        let deleted = vfs.mkdir(ROOT_INO, b"gone", 0, 0, 0o755).unwrap().ino;
        vfs.rmdir(ROOT_INO, b"gone").unwrap();
        let root = vfs.install_external_fixture_for_test(ROOT_INO).unwrap();
        let tree = vfs
            .external_notification_for_test(root, studiofs_vfs::ProjectedChange::Removed)
            .unwrap();
        let invalidator = WinfspKernelInvalidator::new(queue);
        let before = invalidator.invalidation_delivery_failure_count();
        invalidator.inval_projected_directory(deleted, b"media", tree.clone());
        assert_eq!(invalidator.invalidation_delivery_failure_count(), before);
        invalidator.inval_projected_directory(ROOT_INO, b"bad/name", tree);
        assert_eq!(
            invalidator.invalidation_delivery_failure_count(),
            before + 1
        );
    }

    #[test]
    fn byos_open_refuses_destructive_dispositions_but_allows_delete_access() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("byos-open");
        let parent = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap().ino;
        let root = vfs.install_external_fixture_for_test(parent).unwrap();
        let open = |path: &str, options| {
            let name = U16CString::from_str(path).unwrap();
            FileSystemContext::open(
                &ctx,
                name.as_ucstr(),
                options,
                super::DELETE_ACCESS,
                &mut empty_open_file_info(),
            )
        };
        vfs.create(parent, b"local", 0, 0, 0o644).unwrap();
        for access in [super::FILE_READ_DATA_ACCESS, FILE_READ_ATTRIBUTES_ACCESS] {
            let supersede = |path: &str| {
                let name = U16CString::from_str(path).unwrap();
                FileSystemContext::open(
                    &ctx,
                    name.as_ucstr(),
                    0,
                    access,
                    &mut empty_open_file_info(),
                )
            };
            for path in [
                r"\parent\media",
                r"\parent\media\day",
                r"\parent\media\day\clip",
            ] {
                assert_eq!(
                    supersede(path).err().unwrap().to_ntstatus(),
                    super::STATUS_MEDIA_WRITE_PROTECTED.0
                );
            }
            let ordinary = supersede(r"\parent\local").unwrap();
            FileSystemContext::close(&ctx, ordinary);
        }
        let existing = 1 << CREATE_DISPOSITION_SHIFT;
        let delete = existing | super::FILE_DELETE_ON_CLOSE_OPTION;
        for path in [
            r"\parent\media",
            r"\parent\media\clip",
            r"\parent\media\day\clip",
        ] {
            for options in [
                delete,
                0,
                super::FILE_OVERWRITE_DISPOSITION << CREATE_DISPOSITION_SHIFT,
                FILE_OVERWRITE_IF_DISPOSITION << CREATE_DISPOSITION_SHIFT,
            ] {
                assert_eq!(
                    open(path, options).err().unwrap().to_ntstatus(),
                    super::STATUS_MEDIA_WRITE_PROTECTED.0
                );
            }
        }
        assert_eq!(
            open(r"\parent", delete).err().unwrap().to_ntstatus(),
            super::STATUS_MEDIA_WRITE_PROTECTED.0
        );
        for path in [r"\parent\media", r"\parent\media\day"] {
            let name = U16CString::from_str(path).unwrap();
            let handle = FileSystemContext::open(
                &ctx,
                name.as_ucstr(),
                existing,
                super::FILE_READ_DATA_ACCESS | super::FILE_WRITE_DATA_ACCESS,
                &mut empty_open_file_info(),
            )
            .unwrap();
            assert!(handle.is_dir);
            assert_eq!(
                FileSystemContext::set_delete(&ctx, &handle, name.as_ucstr(), true)
                    .unwrap_err()
                    .to_ntstatus(),
                super::STATUS_MEDIA_WRITE_PROTECTED.0
            );
            FileSystemContext::close(&ctx, handle);
        }
        let handle = open(r"\parent\media", existing).unwrap();
        assert_eq!(handle.ino, root);
        FileSystemContext::close(&ctx, handle);
    }

    #[test]
    fn byos_live_binding_refuses_shortcuts_and_bypasses_directory_snapshots() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("byos-mutations");
        let root = vfs.install_external_fixture_for_test(ROOT_INO).unwrap();
        let day = vfs.lookup(root, b"day").unwrap().ino;
        let ino = vfs.lookup(day, b"clip").unwrap().ino;
        let handle = StudioFileHandle::new(ino, false, 0, OpenFlags::RDONLY);
        let name = U16CString::from_str(r"\media\day\clip").unwrap();
        let name = name.as_ucstr();
        let mut info = winfsp::filesystem::FileInfo::default();
        for constrained in [false, true] {
            let err =
                FileSystemContext::write(&ctx, &handle, b"x", 4096, false, constrained, &mut info)
                    .unwrap_err();
            assert_eq!(err.to_ntstatus(), super::STATUS_MEDIA_WRITE_PROTECTED.0);
        }
        for result in [
            FileSystemContext::set_file_size(&ctx, &handle, 4096, true, &mut info),
            FileSystemContext::set_delete(&ctx, &handle, name, true),
            FileSystemContext::set_reparse_point(&ctx, &handle, name, &[]),
            FileSystemContext::delete_reparse_point(&ctx, &handle, name, &[]),
            rename_case(&ctx, ino, r"\media\day\clip", r"\media\day\other", true),
        ] {
            assert_eq!(
                result.unwrap_err().to_ntstatus(),
                super::STATUS_MEDIA_WRITE_PROTECTED.0
            );
        }
        let directory = StudioFileHandle::new(root, true, 0, OpenFlags::RDONLY);
        for _ in 0..2 {
            let lock = directory.dir_buffer.acquire(true, None).unwrap();
            ctx.populate_directory_buffer(&directory, &lock).unwrap();
        }
        let stats = ctx.directory_snapshot_cache.snapshot();
        assert_eq!(
            (stats.hits, stats.misses, stats.occupancy_entries),
            (0, 0, 0)
        );
    }

    #[test]
    fn byos_guards_preserve_ordinary_reparse_errors() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("ordinary-reparse");
        let attr = vfs.create(ROOT_INO, b"ordinary", 0, 0, 0o644).unwrap();
        let handle = StudioFileHandle::new(attr.ino, false, 0, OpenFlags::RDONLY);
        let name = U16CString::from_str(r"\ordinary").unwrap();
        for result in [
            FileSystemContext::set_reparse_point(&ctx, &handle, name.as_ucstr(), &[]),
            FileSystemContext::delete_reparse_point(&ctx, &handle, name.as_ucstr(), &[]),
        ] {
            assert_eq!(
                result.unwrap_err().to_ntstatus(),
                super::STATUS_UNSUCCESSFUL.0
            );
        }
    }

    #[test]
    fn byos_delete_disposition_rejects_a_stale_owner_before_cleanup() {
        let (_tmp, _vfs, ctx, _queue) = make_test_context("byos-set-delete");
        let handle = StudioFileHandle::new(6 << 61, false, 0, OpenFlags::RDONLY);
        let name = U16CString::from_str(r"\media\clip").unwrap();
        let error = <StudioFsContext as FileSystemContext>::set_delete(
            &ctx,
            &handle,
            name.as_ucstr(),
            true,
        )
        .unwrap_err();
        assert_eq!(error.to_ntstatus(), STATUS_OBJECT_NAME_NOT_FOUND.0);
    }

    #[test]
    fn set_delete_rejects_runtime_stats_file_immediately() {
        let (_tmp, _vfs, ctx, _queue) = make_test_context("runtime_stats_set_delete");
        let handle = StudioFileHandle::new(RUNTIME_STATS_FILE_INO, false, 0, OpenFlags::RDWR);
        let file_name = U16CString::from_str(r"\.studiofs-runtime-stats").expect("u16 path");

        let result = <StudioFsContext as FileSystemContext>::set_delete(
            &ctx,
            &handle,
            file_name.as_ucstr(),
            true,
        );

        let status = result
            .expect_err("runtime stats delete should be denied")
            .to_ntstatus();
        assert_eq!(status, STATUS_ACCESS_DENIED.0);
    }

    #[test]
    fn set_delete_cancellation_and_access_denial_for_retained_views() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("retained_view_set_delete");
        vfs.meta()
            .retained_store()
            .expect("retained store")
            .compare_and_set_trash_days(0, 7)
            .expect("set trash days txn")
            .expect("set trash days cas");
        let work = vfs
            .mkdir(ROOT_INO, b"work", 0, 0, 0o755)
            .expect("mkdir work");
        let dir = vfs.mkdir(work.ino, b"dir", 0, 0, 0o755).expect("mkdir dir");
        let nested = vfs
            .mkdir(dir.ino, b"nested", 0, 0, 0o755)
            .expect("mkdir nested");
        let _b = vfs
            .create(nested.ino, b"b.txt", 0, 0, 0o644)
            .expect("create b.txt");
        let _keep = vfs
            .create(dir.ino, b"keep.txt", 0, 0, 0o644)
            .expect("create keep.txt");
        let _ = vfs.readdir(ROOT_INO).expect("materialize trash root");
        let trash = vfs
            .lookup(ROOT_INO, b"$RECYCLE.BIN")
            .expect("lookup trash root");
        vfs.rename(work.ino, b"dir", trash.ino, b"$RSETDEL", false)
            .expect("move dir to trash");

        let r_entry = vfs
            .readdir(trash.ino)
            .expect("readdir trash")
            .into_iter()
            .find(|e| e.name.starts_with(b"$R"))
            .expect("$R view entry");
        let r_name = String::from_utf8(r_entry.name.clone()).expect("utf8 $R name");
        let r_path = U16CString::from_str(format!(r"\$RECYCLE.BIN\{r_name}")).expect("u16 path");
        let r_handle = StudioFileHandle::new(r_entry.ino, true, 0, OpenFlags::RDWR);

        let r_nested = vfs.lookup(r_entry.ino, b"nested").expect("lookup nested");
        vfs.unlink(r_nested.ino, b"b.txt")
            .expect("unlink nested b.txt");
        vfs.rmdir(r_entry.ino, b"nested").expect("rmdir nested");
        assert!(
            vfs.lookup(r_entry.ino, b"nested").is_err(),
            "each completed child delete is permanent mid-Clear"
        );

        // Cancelling the remaining Clear (set_delete(..., false)) keeps the
        // completed child deletes, like a local disk, and keeps the root retained.
        <StudioFsContext as FileSystemContext>::set_delete(
            &ctx,
            &r_handle,
            r_path.as_ucstr(),
            false,
        )
        .expect("set_delete(false) should succeed");
        assert!(
            vfs.lookup(r_entry.ino, b"nested").is_err(),
            "delete cancellation must not resurrect a permanently deleted child"
        );
        assert_eq!(
            vfs.lookup(trash.ino, r_name.as_bytes())
                .expect("cancelled Clear keeps the $R root visible")
                .ino,
            r_entry.ino
        );

        // set_delete(true) must deny when original_parent is ReadOnly instead of reporting DirNotEmpty/Ok.
        vfs.set_acl_rule(work.ino, "*", studiofs_meta::AccessLevel::ReadOnly)
            .expect("set work ReadOnly");
        let status = <StudioFsContext as FileSystemContext>::set_delete(
            &ctx,
            &r_handle,
            r_path.as_ucstr(),
            true,
        )
        .expect_err("set_delete(true) on retained view with ReadOnly original_parent must deny")
        .to_ntstatus();
        assert_eq!(status, STATUS_ACCESS_DENIED.0);
    }

    #[test]
    fn snapshot_read_only_context_rejects_mutations_before_vfs() {
        let tmp = studiofs_test_support::workspace_target_tempdir("snapshot-read-only-context");
        let rt = Arc::new(Runtime::new().expect("runtime"));
        let vfs = make_test_vfs(&tmp, "snapshot-read-only", &rt);
        let queue = WinfspInvalidationQueue::new(&vfs);
        let ctx = StudioFsContext::new_for_tests(vfs.clone(), rt, queue.clone(), true);
        let before = vfs.readdir(ROOT_INO).expect("read root before delete");
        let handle = StudioFileHandle::new(ROOT_INO, true, 0, OpenFlags::RDWR);
        let file_name = U16CString::from_str(r"\snapshot-read-only").expect("u16 path");

        let status = <StudioFsContext as FileSystemContext>::set_delete(
            &ctx,
            &handle,
            file_name.as_ucstr(),
            true,
        )
        .expect_err("snapshot read-only mutation should be denied")
        .to_ntstatus();

        assert_eq!(status, STATUS_ACCESS_DENIED.0);
        assert_eq!(
            vfs.readdir(ROOT_INO).expect("read root after delete").len(),
            before.len(),
            "the bridge must reject before touching VFS state"
        );
    }

    #[test]
    fn cleanup_delete_removes_legacy_directory_after_healing_dangling_children() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("legacy_dir_cleanup_delete");
        let dir = vfs
            .mkdir(ROOT_INO, b"disk-test.dat", 0, 0, 0o755)
            .expect("mkdir legacy dir");
        let child = vfs
            .create(dir.ino, b"disk-test.dat", 0, 0, 0o644)
            .expect("create dangling child");
        vfs.meta()
            .remove_attr(child.ino)
            .expect("remove child attr to simulate legacy ghost entry");

        let handle = StudioFileHandle::new(dir.ino, true, 0, OpenFlags::RDWR);
        let file_name = U16CString::from_str(r"\disk-test.dat").expect("u16 path");

        <StudioFsContext as FileSystemContext>::set_delete(
            &ctx,
            &handle,
            file_name.as_ucstr(),
            true,
        )
        .expect("delete precheck");
        <StudioFsContext as FileSystemContext>::cleanup(
            &ctx,
            &handle,
            Some(file_name.as_ucstr()),
            0x01,
        );

        assert!(
            vfs.meta().lookup(ROOT_INO, b"disk-test.dat").is_err(),
            "cleanup delete should remove the legacy ghost directory entry"
        );
        assert!(
            vfs.getattr(dir.ino).is_err(),
            "cleanup delete should remove the legacy ghost directory inode"
        );
    }

    #[test]
    fn cleanup_delete_removes_legacy_directory_with_stale_file_dentry_kind() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("legacy_dir_kind_mismatch_delete");
        let dir = vfs
            .mkdir(ROOT_INO, b"disk-test.dat", 0, 0, 0o755)
            .expect("mkdir legacy dir");

        let removed = vfs
            .meta()
            .remove_entry(ROOT_INO, b"disk-test.dat")
            .expect("remove original dentry");
        assert_eq!(removed.ino, dir.ino);
        assert_eq!(removed.kind, FileType::Directory);
        vfs.meta()
            .add_entry(
                ROOT_INO,
                b"disk-test.dat",
                &DirEntryValue {
                    ino: dir.ino,
                    kind: FileType::RegularFile,
                },
            )
            .expect("reinsert stale file-kind dentry");

        let handle = StudioFileHandle::new(dir.ino, true, 0, OpenFlags::RDWR);
        let file_name = U16CString::from_str(r"\disk-test.dat").expect("u16 path");

        <StudioFsContext as FileSystemContext>::set_delete(
            &ctx,
            &handle,
            file_name.as_ucstr(),
            true,
        )
        .expect("delete precheck");
        <StudioFsContext as FileSystemContext>::cleanup(
            &ctx,
            &handle,
            Some(file_name.as_ucstr()),
            0x01,
        );

        assert!(
            vfs.meta().lookup(ROOT_INO, b"disk-test.dat").is_err(),
            "cleanup delete should remove the legacy kind-mismatched directory entry"
        );
        assert!(
            vfs.meta().get_attr(dir.ino).is_err(),
            "cleanup delete should remove the legacy kind-mismatched directory inode"
        );
    }

    #[test]
    fn hidden_platform_root_path_component_matches_trashes_root_prefix() {
        assert_eq!(
            hidden_platform_root_path_component(r"\.Trashes"),
            Some(b".Trashes".as_slice())
        );
        assert_eq!(
            hidden_platform_root_path_component(r"\.Trashes\501"),
            Some(b".Trashes".as_slice())
        );
        assert_eq!(
            hidden_platform_root_path_component(r"\.Trashes.  "),
            Some(b".Trashes".as_slice())
        );
        assert_eq!(hidden_platform_root_path_component(r"\visible"), None);
        assert_eq!(hidden_platform_root_path_component(r"\docs\.Trashes"), None);
    }

    #[test]
    fn maybe_hide_platform_root_path_filters_by_first_utf16_component() {
        for path in [r"\visible", r"/visible", r"\", r""] {
            let path = U16CString::from_str(path).expect("u16 path");
            assert!(!maybe_hide_platform_root_path(path.as_ucstr()));
        }

        let hidden = U16CString::from_str(r"\.Trashes\501").expect("u16 hidden path");
        assert!(maybe_hide_platform_root_path(hidden.as_ucstr()));
    }

    #[test]
    fn hidden_non_macos_root_entry_preserves_stale_root_trashes_dentry() {
        let (_tmp, vfs, _ctx, _queue) = make_test_context("hidden-root-trashes-heal");
        let trashes = vfs
            .meta()
            .create_dir(ROOT_INO, b".Trashes", 0, 0, 0o755)
            .expect("seed .Trashes");
        vfs.meta()
            .remove_attr(trashes.ino)
            .expect("remove .Trashes attr to simulate stale entry");

        assert!(
            maybe_hide_platform_root_entry(ROOT_INO, b".Trashes"),
            "hidden root metadata helper should match .Trashes"
        );
        assert_eq!(
            vfs.meta().lookup(ROOT_INO, b".Trashes").unwrap().ino,
            trashes.ino
        );
    }

    #[test]
    fn hidden_non_macos_root_entry_keeps_healthy_trashes_metadata_intact() {
        let (_tmp, vfs, _ctx, _queue) = make_test_context("hidden-root-trashes-healthy");
        let trashes = vfs
            .meta()
            .create_dir(ROOT_INO, b".Trashes", 0, 0, 0o755)
            .expect("seed .Trashes");

        assert!(
            maybe_hide_platform_root_entry(ROOT_INO, b".Trashes"),
            "hidden root metadata helper should still hide healthy .Trashes"
        );
        assert_eq!(
            vfs.meta()
                .lookup(ROOT_INO, b".Trashes")
                .expect("lookup .Trashes")
                .ino,
            trashes.ino,
            "healthy .Trashes metadata should remain available for macOS clients"
        );
    }

    #[test]
    fn cleanup_non_delete_skips_sync_flush_for_clean_inode() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("cleanup_skip_clean");
        let attr = vfs
            .create(ROOT_INO, b"clean-callback.txt", 0, 0, 0o644)
            .expect("create");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file");

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.flush(attr.ino).await }
        })
        .expect("pre-clean flush");

        let before = flush_barrier_calls(&vfs);
        ctx.run_flush_callback(attr.ino, fh)
            .expect("callback flush guard");
        let after = flush_barrier_calls(&vfs);
        assert_eq!(
            after, before,
            "cleanup should skip redundant synchronous flush when inode is clean"
        );

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(fh).await }
        })
        .expect("release_fh");
    }

    #[test]
    fn clean_inode_fast_path_does_not_allocate_flush_gate() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("cleanup_fast_path_gate");
        let attr = vfs
            .create(ROOT_INO, b"clean-fast-path.txt", 0, 0, 0o644)
            .expect("create");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file");

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.flush(attr.ino).await }
        })
        .expect("pre-clean flush");

        assert!(
            ctx.flush_gate_count() == 0,
            "test setup should not have lingering gates"
        );
        ctx.run_flush_callback(attr.ino, fh)
            .expect("callback flush guard");
        assert!(
            ctx.flush_gate_count() == 0,
            "fast path should not allocate per-inode flush gates"
        );

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(fh).await }
        })
        .expect("release_fh");
    }

    #[test]
    fn flush_callback_skips_sync_flush_for_clean_inode() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("flush_skip_clean");
        let attr = vfs
            .create(ROOT_INO, b"clean-flush-callback.txt", 0, 0, 0o644)
            .expect("create");

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.flush(attr.ino).await }
        })
        .expect("pre-clean flush");

        let before = flush_barrier_calls(&vfs);
        ctx.run_flush_callback(attr.ino, 0)
            .expect("callback flush guard");
        let after = flush_barrier_calls(&vfs);
        assert_eq!(
            after, before,
            "flush callback should skip redundant synchronous flush when inode is clean"
        );
    }

    #[test]
    fn repeated_flush_callback_records_clean_skips_after_write_commit() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("flush_callback_repeated");
        let attr = vfs
            .create(ROOT_INO, b"flush-callback-repeated.txt", 0, 0, 0o644)
            .expect("create");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file");

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.write(attr.ino, 0, b"dirty").await }
        })
        .expect("dirty write");
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.flush(attr.ino).await }
        })
        .expect("commit dirty write");

        let callbacks_before = winfsp_callbacks(&vfs);
        let barriers_before = winfsp_foreground_flushes(&vfs);

        ctx.run_flush_callback(attr.ino, fh)
            .expect("first flush callback");
        let after_first_callbacks = winfsp_callbacks(&vfs);
        let after_first_barriers = winfsp_foreground_flushes(&vfs);
        assert_eq!(
            after_first_callbacks.flush,
            callbacks_before.flush + 1,
            "first flush callback should be counted"
        );
        assert_eq!(
            after_first_barriers.flush, barriers_before.flush,
            "first flush callback should not attribute a barrier once write already committed local state"
        );
        assert_eq!(
            after_first_barriers.flush_skipped_clean,
            barriers_before.flush_skipped_clean + 1,
            "first flush callback should be attributed as a clean skip"
        );

        ctx.run_flush_callback(attr.ino, fh)
            .expect("second flush callback");
        let after_second_callbacks = winfsp_callbacks(&vfs);
        let after_second_barriers = winfsp_foreground_flushes(&vfs);
        assert_eq!(
            after_second_callbacks.flush,
            after_first_callbacks.flush + 1,
            "second flush callback should still be counted"
        );
        assert_eq!(
            after_second_barriers.flush, after_first_barriers.flush,
            "second flush callback should not add a barrier once the inode is clean"
        );
        assert_eq!(
            after_second_barriers.flush_skipped_clean,
            after_first_barriers.flush_skipped_clean + 1,
            "second flush callback should also be attributed as a clean skip"
        );

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(fh).await }
        })
        .expect("release_fh");
    }

    #[test]
    fn buffered_write_callback_leaves_inode_dirty_until_explicit_flush() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("write_callback_buffered_until_flush");
        let attr = vfs
            .create(ROOT_INO, b"buffered-write-callback.txt", 0, 0, 0o644)
            .expect("create");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file");
        let handle = StudioFileHandle::new(attr.ino, false, fh, OpenFlags::RDWR);
        let mut file_info = winfsp::filesystem::FileInfo::default();

        <StudioFsContext as FileSystemContext>::write(
            &ctx,
            &handle,
            b"dirty",
            0,
            false,
            false,
            &mut file_info,
        )
        .expect("write callback");

        assert!(
            vfs.inode_has_local_dirty_state(attr.ino),
            "ordinary buffered WinFSP writes should leave local dirty state for explicit flush/close"
        );

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(fh).await }
        })
        .expect("release_fh");
    }

    #[test]
    fn explicit_flush_callback_keeps_buffered_write_volatile_without_foreground_sync_data() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("write_callback_explicit_flush");
        let attr = vfs
            .create(ROOT_INO, b"buffered-write-flush.txt", 0, 0, 0o644)
            .expect("create");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file");
        let handle = StudioFileHandle::new(attr.ino, false, fh, OpenFlags::RDWR);
        let mut file_info = winfsp::filesystem::FileInfo::default();
        let callbacks_before = winfsp_callbacks(&vfs);
        let barriers_before = winfsp_foreground_flushes(&vfs);
        let flush_calls_before = flush_barrier_calls(&vfs);
        let sync_calls_before = sync_data_calls(&vfs);

        <StudioFsContext as FileSystemContext>::write(
            &ctx,
            &handle,
            b"dirty",
            0,
            false,
            false,
            &mut file_info,
        )
        .expect("write callback");
        assert!(
            vfs.inode_has_local_dirty_state(attr.ino),
            "ordinary buffered WinFSP writes should leave local dirty state before explicit flush"
        );

        ctx.run_flush_callback(attr.ino, fh)
            .expect("explicit flush callback");

        let callbacks_after = winfsp_callbacks(&vfs);
        let barriers_after = winfsp_foreground_flushes(&vfs);
        let sync_calls_after = sync_data_calls(&vfs);
        assert_eq!(
            callbacks_after.flush,
            callbacks_before.flush + 1,
            "explicit flush callback should still be observable"
        );
        assert!(
            barriers_after.flush > barriers_before.flush,
            "explicit flush callback should own the WinFSP flush barrier"
        );
        assert!(
            sync_calls_after == sync_calls_before,
            "WinFSP writeback flush should not call fdatasync from the dispatcher"
        );
        assert_eq!(
            flush_barrier_calls(&vfs),
            flush_calls_before,
            "ordinary flush callback should not run a strict local-sync barrier"
        );
        assert!(
            vfs.inode_has_local_dirty_state(attr.ino),
            "ordinary flush should leave buffered local dirty state for the background worker"
        );

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(fh).await }
        })
        .expect("release_fh");
    }

    #[test]
    fn flush_callback_uses_open_handle_attr_after_inode_unlink() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("flush-open-handle-unlink-file-info");
        let attr = vfs
            .create(
                ROOT_INO,
                b"flush-open-handle-unlink-file-info.txt",
                0,
                0,
                0o644,
            )
            .expect("create");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file");
        let handle = StudioFileHandle::new(attr.ino, false, fh, OpenFlags::RDWR);
        let mut file_info = winfsp::filesystem::FileInfo::default();

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.fsync_fh(fh).await }
        })
        .expect("initial strict handle flush");
        vfs.meta()
            .remove_attr(attr.ino)
            .expect("remove authoritative inode");
        vfs.heal_dangling_entry_if_inode_missing(
            ROOT_INO,
            b"flush-open-handle-unlink-file-info.txt",
        )
        .expect("heal missing authoritative inode");
        assert!(vfs.getattr(attr.ino).is_err(), "inode should be absent");

        <StudioFsContext as FileSystemContext>::flush(&ctx, Some(&handle), &mut file_info)
            .expect("open-handle flush must still refresh WinFSP file info");

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(fh).await }
        })
        .expect("release_fh");
    }

    #[test]
    fn buffered_write_cleanup_stays_observational_until_volatile_flush() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("buffered-cleanup-flush");
        let attr = vfs
            .create(ROOT_INO, b"buffered-cleanup-flush.txt", 0, 0, 0o644)
            .expect("create");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file");
        let handle = StudioFileHandle::new(attr.ino, false, fh, OpenFlags::RDWR);
        let mut file_info = winfsp::filesystem::FileInfo::default();
        let callbacks_before = winfsp_callbacks(&vfs);
        let barriers_before = winfsp_foreground_flushes(&vfs);
        let flush_calls_before = flush_barrier_calls(&vfs);
        let sync_calls_before = sync_data_calls(&vfs);

        <StudioFsContext as FileSystemContext>::write(
            &ctx,
            &handle,
            b"buffered-cleanup-flush",
            0,
            false,
            false,
            &mut file_info,
        )
        .expect("write callback");
        assert!(
            vfs.inode_has_local_dirty_state(attr.ino),
            "ordinary buffered WinFSP writes should leave local dirty state before cleanup"
        );
        assert_eq!(
            vfs.write_path_observability_snapshot()
                .landing_zone
                .recoverable_segments,
            0,
            "ordinary writeback should not create recoverable landing records"
        );

        ctx.run_cleanup_non_delete_callback(attr.ino, fh);
        let after_cleanup_callbacks = winfsp_callbacks(&vfs);
        let after_cleanup_barriers = winfsp_foreground_flushes(&vfs);
        assert_eq!(
            after_cleanup_callbacks.cleanup,
            callbacks_before.cleanup + 1,
            "non-delete cleanup should still be observable for buffered writes"
        );
        assert_eq!(
            after_cleanup_barriers.cleanup, barriers_before.cleanup,
            "non-delete cleanup must not reclaim foreground barrier ownership for buffered writes"
        );
        assert_eq!(
            after_cleanup_barriers.cleanup_skipped_clean, barriers_before.cleanup_skipped_clean,
            "non-delete cleanup should not be attributed as a clean-skip barrier"
        );
        assert!(
            ctx.has_deferred_cleanup_hint(attr.ino),
            "cleanup should defer buffered dirty state to explicit flush or last close"
        );

        ctx.run_flush_callback(attr.ino, fh)
            .expect("explicit flush callback");
        assert!(
            !ctx.has_deferred_cleanup_hint(attr.ino),
            "explicit flush should clear the deferred cleanup hint before returning"
        );
        assert!(
            vfs.inode_has_local_dirty_state(attr.ino),
            "ordinary flush should leave buffered local dirty state for the background worker"
        );
        let after_flush_barriers = winfsp_foreground_flushes(&vfs);
        let sync_calls_after = sync_data_calls(&vfs);
        assert!(
            after_flush_barriers.flush >= barriers_before.flush,
            "explicit flush should not lose flush barrier accounting for buffered dirty state"
        );
        assert!(
            sync_calls_after == sync_calls_before,
            "WinFSP writeback flush should not force fdatasync after buffered writes"
        );
        assert_eq!(
            flush_barrier_calls(&vfs),
            flush_calls_before,
            "ordinary flush should not run a strict local-sync barrier"
        );
        assert_eq!(
            vfs.write_path_observability_snapshot()
                .landing_zone
                .recoverable_segments,
            0,
            "explicit flush should not invent landing records"
        );

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(fh).await }
        })
        .expect("release_fh");
    }

    #[test]
    fn buffered_write_last_handle_close_owns_fallback_barrier_after_cleanup() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("buffered-cleanup-close");
        let attr = vfs
            .create(ROOT_INO, b"buffered-cleanup-close.txt", 0, 0, 0o644)
            .expect("create");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file");
        let handle = StudioFileHandle::new(attr.ino, false, fh, OpenFlags::RDWR);
        let mut file_info = winfsp::filesystem::FileInfo::default();
        let barriers_before = winfsp_foreground_flushes(&vfs);
        let flush_calls_before = flush_barrier_calls(&vfs);

        <StudioFsContext as FileSystemContext>::write(
            &ctx,
            &handle,
            b"buffered-cleanup-close",
            0,
            false,
            false,
            &mut file_info,
        )
        .expect("write callback");
        assert!(
            vfs.inode_has_local_dirty_state(attr.ino),
            "ordinary buffered WinFSP writes should leave local dirty state before cleanup"
        );
        assert_eq!(
            vfs.write_path_observability_snapshot()
                .landing_zone
                .recoverable_segments,
            0,
            "ordinary writeback should not create recoverable landing records"
        );
        ctx.run_cleanup_non_delete_callback(attr.ino, fh);
        assert!(
            ctx.has_deferred_cleanup_hint(attr.ino),
            "cleanup should defer buffered dirty state to last close"
        );

        ctx.run_close_callback(attr.ino, fh);
        let after_close_barriers = winfsp_foreground_flushes(&vfs);
        assert_eq!(
            after_close_barriers.cleanup, barriers_before.cleanup,
            "cleanup should remain observational before buffered-write close fallback"
        );
        assert!(
            after_close_barriers.close >= barriers_before.close,
            "last-handle close should not lose foreground close accounting for buffered dirty state"
        );
        assert!(
            flush_barrier_calls(&vfs) == flush_calls_before,
            "last-handle close must not run the local barrier before returning to WinFSP"
        );
        assert!(
            vfs.inode_has_local_dirty_state(attr.ino),
            "last-handle close should leave dirty state to the deferred drain after returning"
        );
        assert!(
            wait_until(std::time::Duration::from_secs(2), || {
                !vfs.inode_has_local_dirty_state(attr.ino)
            }),
            "deferred last-handle close should eventually drain buffered local dirty state"
        );
        assert_eq!(
            vfs.write_path_observability_snapshot()
                .landing_zone
                .recoverable_segments,
            0,
            "last-handle close should not invent landing records"
        );
        assert_eq!(
            vfs.open_count(attr.ino),
            0,
            "close should release the handle"
        );
    }

    #[test]
    fn write_create_options_select_expected_local_sync_policy_by_create_options() {
        assert_eq!(
            write_local_sync_policy_from_create_options(0),
            LocalSyncPolicy::Opportunistic
        );
        assert_eq!(
            write_local_sync_policy_from_create_options(FILE_WRITE_THROUGH_CREATE_OPTION),
            LocalSyncPolicy::WriteThrough
        );
        assert_eq!(
            write_local_sync_policy_from_create_options(
                FILE_NO_INTERMEDIATE_BUFFERING_CREATE_OPTION
            ),
            LocalSyncPolicy::WriteThrough
        );
        assert_eq!(
            write_local_sync_policy_from_create_options(
                FILE_WRITE_THROUGH_CREATE_OPTION | FILE_NO_INTERMEDIATE_BUFFERING_CREATE_OPTION
            ),
            LocalSyncPolicy::WriteThrough
        );
        assert_eq!(
            write_local_sync_policy_from_create_parameters(0, FILE_FLAG_WRITE_THROUGH_ATTRIBUTE),
            LocalSyncPolicy::WriteThrough
        );
    }

    #[test]
    fn write_through_write_callback_commits_local_state_immediately() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("write_callback_write_through");
        let attr = vfs
            .create(ROOT_INO, b"write-through-callback.txt", 0, 0, 0o644)
            .expect("create");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file");
        let handle = StudioFileHandle::new_with_local_sync_policy(
            attr.ino,
            false,
            fh,
            OpenFlags::RDWR,
            write_local_sync_policy_from_create_options(
                FILE_WRITE_THROUGH_CREATE_OPTION | FILE_NO_INTERMEDIATE_BUFFERING_CREATE_OPTION,
            ),
        );
        let mut file_info = winfsp::filesystem::FileInfo::default();
        let flush_calls_before = flush_barrier_calls(&vfs);
        let sync_calls_before = sync_data_calls(&vfs);

        <StudioFsContext as FileSystemContext>::write(
            &ctx,
            &handle,
            b"durable",
            0,
            false,
            false,
            &mut file_info,
        )
        .expect("write callback");

        assert_eq!(
            vfs.open_count(attr.ino),
            1,
            "write-through durability must not release the handle"
        );
        assert!(
            sync_data_calls(&vfs) > sync_calls_before,
            "write-through / unbuffered WinFSP writes must cross a local payload sync barrier"
        );
        assert!(
            flush_barrier_calls(&vfs) > flush_calls_before,
            "write-through / unbuffered WinFSP writes must commit local metadata before returning"
        );
        assert!(
            !vfs.inode_has_local_dirty_state(attr.ino),
            "write-through / unbuffered WinFSP writes should leave no deferred local dirty state"
        );
        let write_path = vfs.write_path_observability_snapshot().winfsp_write_path;
        assert_eq!(
            write_path.write_through_calls, 1,
            "write-through callbacks should be attributed separately from strict writes"
        );
        assert_eq!(
            write_path.strict_calls, 0,
            "write-through callbacks should not be reported as ordinary strict writes"
        );
        let sync_calls_after_write = sync_data_calls(&vfs);
        let flush_calls_after_write = flush_barrier_calls(&vfs);

        ctx.run_flush_callback(attr.ino, fh)
            .expect("flush callback");
        assert_eq!(
            sync_data_calls(&vfs),
            sync_calls_after_write,
            "explicit flush after write-through should be clean"
        );
        assert_eq!(
            flush_barrier_calls(&vfs),
            flush_calls_after_write,
            "explicit flush after write-through should not commit another local metadata barrier"
        );
        assert!(
            !vfs.inode_has_local_dirty_state(attr.ino),
            "explicit flush after write-through should remain clean"
        );

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(fh).await }
        })
        .expect("release_fh");
    }

    #[test]
    fn byos_async_write_checks_owner_before_constrained_eof() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("byos-write-async");
        let handle = StudioFileHandle::new(6 << 61, false, 0, OpenFlags::RDONLY);
        for constrained in [true, false] {
            let mut info = winfsp::filesystem::FileInfo::default();
            let error = ctx
                .rt
                .block_on(AsyncFileSystemContext::write_async(
                    &ctx,
                    &handle,
                    b"x",
                    u64::MAX - 1,
                    false,
                    constrained,
                    &mut info,
                ))
                .unwrap_err();
            assert_eq!(error.to_ntstatus(), STATUS_OBJECT_NAME_NOT_FOUND.0);
            assert_eq!(winfsp_callbacks(&vfs).write, 0);
        }
    }

    #[test]
    fn write_through_async_write_commits_local_state_immediately() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("write_async_write_through");
        let attr = vfs
            .create(ROOT_INO, b"write-through-async.txt", 0, 0, 0o644)
            .expect("create");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file");
        let handle = StudioFileHandle::new_with_local_sync_policy(
            attr.ino,
            false,
            fh,
            OpenFlags::RDWR,
            write_local_sync_policy_from_create_options(FILE_WRITE_THROUGH_CREATE_OPTION),
        );
        let mut file_info = winfsp::filesystem::FileInfo::default();
        let flush_calls_before = flush_barrier_calls(&vfs);
        let sync_calls_before = sync_data_calls(&vfs);

        ctx.rt
            .block_on(AsyncFileSystemContext::write_async(
                &ctx,
                &handle,
                b"durable",
                0,
                false,
                false,
                &mut file_info,
            ))
            .expect("write_async");

        assert!(
            sync_data_calls(&vfs) > sync_calls_before,
            "write-through async WinFSP writes must cross a local payload sync barrier"
        );
        assert!(
            flush_barrier_calls(&vfs) > flush_calls_before,
            "write-through async WinFSP writes must commit local metadata before completion"
        );
        assert!(
            !vfs.inode_has_local_dirty_state(attr.ino),
            "write-through async WinFSP writes should leave no deferred local dirty state"
        );

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(fh).await }
        })
        .expect("release_fh");
    }

    #[test]
    fn foreground_flush_keeps_dirty_state_before_handle_close() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("foreground_flush_then_close");
        let attr = vfs
            .create(ROOT_INO, b"deferred-flush-then-close.txt", 0, 0, 0o644)
            .expect("create");
        let fh1 = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file fh1");
        let fh2 = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file fh2");
        let handle = StudioFileHandle::new(attr.ino, false, fh1, OpenFlags::RDWR);
        let mut file_info = winfsp::filesystem::FileInfo::default();

        <StudioFsContext as FileSystemContext>::write(
            &ctx,
            &handle,
            b"flush-before-close",
            0,
            false,
            false,
            &mut file_info,
        )
        .expect("write callback");
        assert!(
            vfs.inode_has_local_dirty_state(attr.ino),
            "write callback should leave local dirty state for explicit flush"
        );

        ctx.run_flush_callback(attr.ino, fh1)
            .expect("flush callback");
        assert!(
            vfs.inode_has_local_dirty_state(attr.ino),
            "ordinary flush should leave dirty state for deferred materialization"
        );
        ctx.run_close_callback(attr.ino, fh1);
        assert_eq!(
            vfs.open_count(attr.ino),
            1,
            "closing one handle should leave the second handle open"
        );
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(fh2).await }
        })
        .expect("release_fh");
    }

    #[test]
    fn concurrent_flush_callbacks_all_record_clean_skips_after_write_commit() {
        const CONCURRENT_FLUSH_CALLBACKS: usize = 4;
        let (_tmp, vfs, ctx, _queue) = make_test_context("flush_callback_concurrent");
        let attr = vfs
            .create(ROOT_INO, b"flush-callback-concurrent.txt", 0, 0, 0o644)
            .expect("create");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file");

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.write(attr.ino, 0, b"dirty").await }
        })
        .expect("dirty write");
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.flush(attr.ino).await }
        })
        .expect("commit dirty write");

        let callbacks_before = winfsp_callbacks(&vfs);
        let barriers_before = winfsp_foreground_flushes(&vfs);
        let flush_calls_before = flush_barrier_calls(&vfs);
        let ctx = Arc::new(ctx);
        // Keep the fanout intentionally small so constrained Windows runners
        // still exercise the coalescing path without oversubscribing threads.
        let start = Arc::new(Barrier::new(CONCURRENT_FLUSH_CALLBACKS));
        let mut joins = Vec::new();
        for _ in 0..CONCURRENT_FLUSH_CALLBACKS {
            let ctx = Arc::clone(&ctx);
            let start = Arc::clone(&start);
            let ino = attr.ino;
            joins.push(std::thread::spawn(move || {
                start.wait();
                ctx.run_flush_callback(ino, fh)
                    .expect("concurrent flush callback");
            }));
        }
        for join in joins {
            join.join().expect("flush thread join");
        }

        let callbacks_after = winfsp_callbacks(&vfs);
        let barriers_after = winfsp_foreground_flushes(&vfs);
        let flush_calls_after = flush_barrier_calls(&vfs);
        assert_eq!(
            callbacks_after.flush,
            callbacks_before.flush + CONCURRENT_FLUSH_CALLBACKS as u64,
            "all concurrent flush callbacks should still be observable"
        );
        assert_eq!(
            barriers_after.flush, barriers_before.flush,
            "concurrent flush callbacks should not claim a barrier once write already committed local state"
        );
        assert_eq!(
            barriers_after.flush_skipped_clean,
            barriers_before.flush_skipped_clean + CONCURRENT_FLUSH_CALLBACKS as u64,
            "all concurrent flush callbacks should be attributed as clean skips"
        );
        assert_eq!(
            flush_calls_after, flush_calls_before,
            "concurrent explicit flush callbacks should not trigger ordered flushes after write already committed local state"
        );

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(fh).await }
        })
        .expect("release_fh");
    }

    #[test]
    fn explicit_flush_callback_keeps_write_committed_inode_hint_free() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("cleanup_hint_cleared_by_flush");
        let attr = vfs
            .create(ROOT_INO, b"cleanup-hint-cleared-by-flush.txt", 0, 0, 0o644)
            .expect("create");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file");

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.write(attr.ino, 0, b"dirty").await }
        })
        .expect("dirty write");
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.flush(attr.ino).await }
        })
        .expect("commit dirty write");

        ctx.run_cleanup_non_delete_callback(attr.ino, fh);
        assert!(
            !ctx.has_deferred_cleanup_hint(attr.ino),
            "cleanup should not leave a deferred-close hint once write already committed local state"
        );

        ctx.run_flush_callback(attr.ino, fh)
            .expect("explicit flush callback");
        assert!(
            !ctx.has_deferred_cleanup_hint(attr.ino),
            "explicit flush should leave the inode hint-free"
        );

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(fh).await }
        })
        .expect("release_fh");
    }

    #[test]
    fn nonfinal_close_on_write_committed_inode_keeps_no_deferred_hint() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("cleanup_nonfinal_close_then_final");
        let attr = vfs
            .create(
                ROOT_INO,
                b"cleanup-nonfinal-close-then-final.txt",
                0,
                0,
                0o644,
            )
            .expect("create");
        let fh1 = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open first handle");
        let fh2 = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open second handle");

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.write(attr.ino, 0, b"dirty").await }
        })
        .expect("dirty write");
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.flush(attr.ino).await }
        })
        .expect("commit dirty write");

        let callbacks_before = winfsp_callbacks(&vfs);
        let barriers_before = winfsp_foreground_flushes(&vfs);
        let flush_calls_before = flush_barrier_calls(&vfs);

        ctx.run_cleanup_non_delete_callback(attr.ino, fh1);
        assert!(
            !ctx.has_deferred_cleanup_hint(attr.ino),
            "cleanup should not defer a barrier once write already committed local state"
        );

        ctx.run_close_callback(attr.ino, fh1);
        let callbacks_after_first_close = winfsp_callbacks(&vfs);
        let barriers_after_first_close = winfsp_foreground_flushes(&vfs);
        let flush_calls_after_first_close = flush_barrier_calls(&vfs);
        assert!(
            !ctx.has_deferred_cleanup_hint(attr.ino),
            "closing a non-final handle should keep the inode hint-free"
        );
        assert_eq!(
            callbacks_after_first_close.close,
            callbacks_before.close + 1,
            "non-final close should still be counted"
        );
        assert_eq!(
            barriers_after_first_close.close, barriers_before.close,
            "non-final close must not claim the last-handle fallback barrier"
        );
        assert_eq!(
            barriers_after_first_close.close_skipped_clean, barriers_before.close_skipped_clean,
            "non-final close should not look like a clean last-handle release"
        );
        assert_eq!(
            flush_calls_after_first_close, flush_calls_before,
            "non-final close must not drain dirty local state"
        );
        assert_eq!(
            vfs.open_count(attr.ino),
            1,
            "one writable handle should remain open after the non-final close"
        );

        ctx.run_close_callback(attr.ino, fh2);
        let callbacks_after_second_close = winfsp_callbacks(&vfs);
        let barriers_after_second_close = winfsp_foreground_flushes(&vfs);
        let flush_calls_after_second_close = flush_barrier_calls(&vfs);
        assert!(
            !ctx.has_deferred_cleanup_hint(attr.ino),
            "the final close should also leave the inode hint-free"
        );
        assert_eq!(
            callbacks_after_second_close.close,
            callbacks_before.close + 2,
            "both close callbacks should be observable"
        );
        assert_eq!(
            barriers_after_second_close.close, barriers_before.close,
            "the final close should not own a deferred cleanup barrier once write already committed local state"
        );
        assert_eq!(
            barriers_after_second_close.close_skipped_clean,
            barriers_before.close_skipped_clean + 1,
            "the final close should be classified as a clean skip"
        );
        assert_eq!(
            flush_calls_after_second_close, flush_calls_before,
            "the final close should not drain local state again after write already committed it"
        );
        assert_eq!(
            vfs.open_count(attr.ino),
            0,
            "all handles should be closed after the final close"
        );
    }

    #[test]
    fn repeated_cleanup_callback_on_write_committed_inode_leaves_clean_close() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("cleanup_callback_repeated");
        let attr = vfs
            .create(ROOT_INO, b"cleanup-callback-repeated.txt", 0, 0, 0o644)
            .expect("create");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file");

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.write(attr.ino, 0, b"dirty").await }
        })
        .expect("dirty write");
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.flush(attr.ino).await }
        })
        .expect("commit dirty write");

        let callbacks_before = winfsp_callbacks(&vfs);
        let barriers_before = winfsp_foreground_flushes(&vfs);

        ctx.run_cleanup_non_delete_callback(attr.ino, fh);
        let after_first_callbacks = winfsp_callbacks(&vfs);
        let after_first_barriers = winfsp_foreground_flushes(&vfs);
        assert_eq!(
            after_first_callbacks.cleanup,
            callbacks_before.cleanup + 1,
            "first cleanup callback should be counted"
        );
        assert_eq!(
            after_first_barriers.cleanup, barriers_before.cleanup,
            "cleanup callback should no longer attribute a foreground barrier"
        );
        assert_eq!(
            after_first_barriers.cleanup_skipped_clean, barriers_before.cleanup_skipped_clean,
            "cleanup callback should not be recorded as a clean-skip barrier either"
        );

        ctx.run_cleanup_non_delete_callback(attr.ino, fh);
        let after_second_callbacks = winfsp_callbacks(&vfs);
        let after_second_barriers = winfsp_foreground_flushes(&vfs);
        assert_eq!(
            after_second_callbacks.cleanup,
            after_first_callbacks.cleanup + 1,
            "second cleanup callback should still be counted"
        );
        assert_eq!(
            after_second_barriers.cleanup, after_first_barriers.cleanup,
            "repeated cleanup callbacks should not add foreground barriers"
        );
        assert_eq!(
            after_second_barriers.cleanup_skipped_clean, after_first_barriers.cleanup_skipped_clean,
            "repeated cleanup callbacks should not create clean-skip attribution"
        );

        let flush_calls_before_close = flush_barrier_calls(&vfs);
        ctx.run_close_callback(attr.ino, fh);
        let after_close_barriers = winfsp_foreground_flushes(&vfs);
        let flush_calls_after_close = flush_barrier_calls(&vfs);
        assert_eq!(
            after_close_barriers.close, barriers_before.close,
            "close should not own a fallback barrier once write already committed local state"
        );
        assert_eq!(
            after_close_barriers.close_skipped_clean,
            barriers_before.close_skipped_clean + 1,
            "close should be attributed as a clean skip after repeated cleanup callbacks"
        );
        assert_eq!(
            flush_calls_after_close, flush_calls_before_close,
            "close should not drain the inode again after write already committed local state"
        );
    }

    #[test]
    fn dirty_handle_lifecycle_on_write_committed_inode_stays_clean() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("dirty_handle_cleanup_close");
        let attr = vfs
            .create(ROOT_INO, b"dirty-handle-close.txt", 0, 0, 0o644)
            .expect("create");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file");

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.write(attr.ino, 0, b"dirty").await }
        })
        .expect("dirty write");
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.flush(attr.ino).await }
        })
        .expect("commit dirty write");

        let callbacks_before = winfsp_callbacks(&vfs);
        let barriers_before = winfsp_foreground_flushes(&vfs);

        ctx.run_cleanup_non_delete_callback(attr.ino, fh);
        let after_cleanup_callbacks = winfsp_callbacks(&vfs);
        let after_cleanup_barriers = winfsp_foreground_flushes(&vfs);
        assert_eq!(
            after_cleanup_callbacks.cleanup,
            callbacks_before.cleanup + 1,
            "cleanup should be counted in the dirty-handle lifecycle"
        );
        assert_eq!(
            after_cleanup_barriers.cleanup, barriers_before.cleanup,
            "dirty-handle lifecycle should not attribute a foreground barrier to cleanup"
        );

        ctx.run_close_callback(attr.ino, fh);
        let after_close_callbacks = winfsp_callbacks(&vfs);
        let after_close_barriers = winfsp_foreground_flushes(&vfs);
        assert_eq!(
            after_close_callbacks.close,
            callbacks_before.close + 1,
            "close should be counted after cleanup"
        );
        assert_eq!(
            after_close_barriers.close, barriers_before.close,
            "close should not own a deferred barrier once write already committed local state"
        );
        assert_eq!(
            after_close_barriers.close_skipped_clean,
            barriers_before.close_skipped_clean + 1,
            "last-handle close should be attributed as a clean release"
        );
        assert_eq!(
            vfs.open_count(attr.ino),
            0,
            "close should release the handle"
        );
    }

    #[test]
    fn last_handle_close_after_write_commit_is_clean_skip_without_cleanup() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("dirty_last_handle_close_fallback");
        let attr = vfs
            .create(ROOT_INO, b"dirty-close-fallback.txt", 0, 0, 0o644)
            .expect("create");
        let fh = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("open_file");

        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.write(attr.ino, 0, b"dirty").await }
        })
        .expect("dirty write");
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.flush(attr.ino).await }
        })
        .expect("commit dirty write");

        let callbacks_before = winfsp_callbacks(&vfs);
        let barriers_before = winfsp_foreground_flushes(&vfs);
        let flush_calls_before = flush_barrier_calls(&vfs);

        ctx.run_close_callback(attr.ino, fh);

        let callbacks_after = winfsp_callbacks(&vfs);
        let barriers_after = winfsp_foreground_flushes(&vfs);
        let flush_calls_after = flush_barrier_calls(&vfs);
        assert_eq!(
            callbacks_after.close,
            callbacks_before.close + 1,
            "close should still be counted when it owns the last-handle fallback path"
        );
        assert_eq!(
            barriers_after.close, barriers_before.close,
            "close should not attribute a fallback barrier when write already committed local state"
        );
        assert_eq!(
            barriers_after.close_skipped_clean,
            barriers_before.close_skipped_clean + 1,
            "last-handle close should look like a clean release"
        );
        assert_eq!(
            flush_calls_after, flush_calls_before,
            "release_fh should not drain local state again after write already committed it"
        );
        assert_eq!(
            vfs.open_count(attr.ino),
            0,
            "close should release the last handle even when it performs the fallback barrier"
        );
    }

    #[test]
    fn winfsp_invalidator_enqueues_inode_numbers() {
        let (_tmp, _vfs, _ctx, queue) = make_test_context("invalidator-enqueue");
        let invalidator = WinfspKernelInvalidator::new(queue.clone());

        invalidator.inval_inode(42);
        invalidator.inval_inode(7);

        assert_eq!(queue.drain(), vec![7, 42]);
    }

    #[test]
    fn winfsp_invalidation_queue_reconciles_overflow_without_blocking() {
        let (_tmp, vfs, _ctx, queue) = make_test_context("invalidation-backpressure");
        let attr = vfs
            .create(ROOT_INO, b"overflow", 0, 0, 0o644)
            .expect("create");
        let capacity = super::invalidation::WINFSP_INVALIDATION_QUEUE_CAPACITY;
        for ino in 10_000..10_000 + capacity as u64 {
            queue.push(ino);
        }

        let producer_queue = Arc::clone(&queue);
        let (finished_tx, finished_rx) = std::sync::mpsc::channel();
        let producer = std::thread::spawn(move || {
            producer_queue.push(attr.ino);
            finished_tx.send(()).expect("test producer finished");
        });

        assert!(
            finished_rx
                .recv_timeout(std::time::Duration::from_secs(1))
                .is_ok(),
            "a full queue must not block a foreground producer"
        );
        producer.join().expect("test producer should join");
        assert_eq!(queue.drain().len(), capacity);
        assert_eq!(queue.delivery_snapshot().failed_notifications, 1);
        assert!(
            !queue.is_empty(),
            "overflow must retain reconciliation work"
        );
        assert!(queue.pending_delivery_age_ms().is_some());
        assert!(
            queue.drain().contains(&attr.ino),
            "retry without another mutation"
        );
    }

    #[test]
    fn winfsp_invalidation_queue_retains_order_storage_across_drains() {
        let (_tmp, _vfs, _ctx, queue) = make_test_context("invalidation-drain-storage");
        let first = [31, 11, 19];
        queue.extend(first);
        let capacity = queue.order_capacity();
        assert!(capacity >= first.len());

        assert_eq!(queue.drain(), vec![11, 19, 31]);
        assert!(queue.order_capacity() >= capacity);

        let second = [37, 13, 23];
        queue.extend(second);
        assert!(queue.order_capacity() >= capacity);
        assert_eq!(queue.drain(), vec![13, 23, 37]);
        assert!(queue.order_capacity() >= capacity);
    }

    #[test]
    fn overflow_reconciliation_skips_open_unlinked_inode() {
        let (_tmp, vfs, ctx, queue) = make_test_context("overflow-unlinked");
        let file = vfs.create(ROOT_INO, b"gone", 0, 0, 0o644).unwrap();
        let handle = vfs.open_file(file.ino, OpenFlags::RDONLY, false).unwrap();
        vfs.unlink(ROOT_INO, b"gone").unwrap();
        assert_eq!(vfs.meta().get_attr(file.ino).unwrap().nlink, 0);
        let capacity = super::invalidation::WINFSP_INVALIDATION_QUEUE_CAPACITY;
        queue.extend(10_000..10_000 + capacity as u64);
        queue.push(file.ino);
        assert!(ctx.should_notify().is_none());
        let failures = queue.delivery_snapshot().failed_notifications;
        let mut prepared = ctx.should_notify().expect("root notification");
        assert!(
            prepared
                .iter()
                .all(|notification| notification.ino != file.ino)
        );
        prepared.mark_published();
        drop(prepared);
        assert_eq!(queue.delivery_snapshot().failed_notifications, failures);
        assert!(queue.is_empty());
        ctx.spawn_wait(async move { vfs.release_fh(handle).await })
            .unwrap();
    }

    #[test]
    fn overflow_reconciliation_preserves_writer_deferral() {
        let (_tmp, vfs, ctx, queue) = make_test_context("overflow-writer-deferral");
        let attr = vfs
            .create(ROOT_INO, b"overflow", 0, 0, 0o644)
            .expect("create");
        let writer = vfs
            .open_file(attr.ino, OpenFlags::RDWR, false)
            .expect("writer");
        let capacity = super::invalidation::WINFSP_INVALIDATION_QUEUE_CAPACITY;
        queue.extend(10_000..10_000 + capacity as u64);
        queue.push(attr.ino);
        assert!(ctx.should_notify().is_none(), "filler inodes do not exist");
        let mut prepared = ctx.should_notify().expect("root reconciliation");
        assert!(
            !prepared
                .iter()
                .any(|notification| notification.ino == attr.ino)
        );
        prepared.mark_published();
        drop(prepared);
        assert!(!queue.is_empty(), "writer target must remain deferred");
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(writer).await }
        })
        .expect("release writer");
        let mut prepared = ctx
            .should_notify()
            .expect("writer notification after release");
        assert!(
            prepared
                .iter()
                .any(|notification| notification.ino == attr.ino)
        );
        prepared.mark_published();
        drop(prepared);
        assert!(queue.is_empty());
    }

    #[test]
    fn winfsp_invalidation_queue_push_after_close_is_nonblocking() {
        let (_tmp, _vfs, _ctx, queue) = make_test_context("invalidation-close");
        queue.close();

        let producer_queue = Arc::clone(&queue);
        let (finished_tx, finished_rx) = std::sync::mpsc::channel();
        let producer = std::thread::spawn(move || {
            producer_queue.push(1);
            finished_tx.send(()).expect("test producer finished");
        });
        finished_rx
            .recv_timeout(std::time::Duration::from_secs(1))
            .expect("closed queue should reject producer immediately");
        producer.join().expect("test producer should join");
        assert_eq!(queue.delivery_snapshot().failed_notifications, 1);
    }

    #[test]
    fn writer_deferral_uses_known_inode_not_current_path_owner() {
        use studiofs_meta::coherence::{InvalidationBatch, InvalidationIntent};
        use studiofs_vfs::coherence::InvalidationAcceptance;
        let (_tmp, vfs, ctx, queue) = make_test_context("known-inode-deferral");
        let quiet = vfs
            .create(ROOT_INO, b"quiet", 0, 0, 0o644)
            .expect("create quiet");
        let busy = vfs
            .create(ROOT_INO, b"busy", 0, 0, 0o644)
            .expect("create busy");
        let _fh = vfs
            .open_file(busy.ino, OpenFlags::RDWR, false)
            .expect("writer");
        // The path `\busy` currently resolves to the writer-owned inode, but
        // the notification targets `quiet`; only the known inode decides.
        let invalidator = WinfspKernelInvalidator::new(queue.clone());
        assert_eq!(
            invalidator.invalidate_batch(
                &InvalidationBatch {
                    generation: 1,
                    intents: vec![InvalidationIntent::Entry {
                        parent: ROOT_INO,
                        name: b"busy".to_vec(),
                        ino: Some(quiet.ino),
                        ancestors: None,
                    }]
                },
                true
            ),
            InvalidationAcceptance::Queued
        );
        assert_eq!(queue.delivery_snapshot().deferred_notifications, 0);

        let prepared = <StudioFsContext as winfsp::notify::NotifyingFileSystemContext<
            PreparedWinfspNotifications,
        >>::should_notify(&ctx)
        .expect("preparation must not defer the quiet inode");
        assert_eq!(
            prepared
                .iter()
                .map(|notification| (notification.ino, notification.path.as_str()))
                .collect::<Vec<_>>(),
            vec![(quiet.ino, r"\busy")]
        );
        assert_eq!(queue.delivery_snapshot().deferred_notifications, 0);
        drop(prepared);
        queue.drain();

        // Positive control: the writer-owned inode is still deferred.
        assert_eq!(
            invalidator.invalidate_batch(
                &InvalidationBatch {
                    generation: 2,
                    intents: vec![InvalidationIntent::Entry {
                        parent: ROOT_INO,
                        name: b"busy".to_vec(),
                        ino: Some(busy.ino),
                        ancestors: None,
                    }]
                },
                true
            ),
            InvalidationAcceptance::Failed
        );
        assert_eq!(queue.delivery_snapshot().deferred_notifications, 1);
    }

    #[test]
    fn should_notify_drains_and_deduplicates_queue() {
        let (_tmp, vfs, ctx, queue) = make_test_context("notify_dedup");
        let alpha = vfs
            .create(ROOT_INO, b"alpha.txt", 0, 0, 0o644)
            .expect("create alpha");
        let beta = vfs
            .create(ROOT_INO, b"beta.txt", 0, 0, 0o644)
            .expect("create beta");
        queue.extend([beta.ino, alpha.ino, beta.ino, alpha.ino]);
        let queued_metrics = vfs.write_path_observability_snapshot().fuse_invalidation;
        assert_eq!(queued_metrics.queue_depth, 2);
        assert_eq!(queued_metrics.queue_peak, 2);
        assert_eq!(queued_metrics.coalesced, 2);

        let first = <StudioFsContext as winfsp::notify::NotifyingFileSystemContext<
            PreparedWinfspNotifications,
        >>::should_notify(&ctx)
        .expect("prepared notifications");
        assert_eq!(
            first
                .iter()
                .map(|notification| notification.ino)
                .collect::<Vec<_>>(),
            vec![beta.ino, alpha.ino],
            "notification order follows first enqueue rather than inode number"
        );
        assert!(
            queue.is_empty(),
            "queue should be drained after should_notify"
        );
        let invalidation_metrics = vfs.write_path_observability_snapshot().fuse_invalidation;
        assert_eq!(invalidation_metrics.queue_depth, 0);
        assert_eq!(invalidation_metrics.queue_peak, 2);
        assert_eq!(invalidation_metrics.coalesced, 2);

        let second = <StudioFsContext as winfsp::notify::NotifyingFileSystemContext<
            PreparedWinfspNotifications,
        >>::should_notify(&ctx);
        assert!(second.is_none());
    }

    #[test]
    fn winfsp_invalidation_queue_resets_peak_and_coalescing_metrics() {
        let (_tmp, vfs, _ctx, queue) = make_test_context("invalidation-metrics-reset");
        vfs.set_kernel_invalidator(Arc::new(WinfspKernelInvalidator::new(queue.clone())));

        queue.push(7);
        queue.push(7);
        queue.push(8);

        vfs.reset_diagnostics_observability();
        queue.push(9);

        let metrics = vfs.write_path_observability_snapshot().fuse_invalidation;
        assert_eq!(metrics.queue_depth, 3);
        assert_eq!(metrics.queue_peak, 3);
        assert_eq!(metrics.coalesced, 0);
    }

    #[test]
    fn unchanged_invalidation_metrics_skip_snapshot_but_coalescing_publishes() {
        use studiofs_meta::coherence::{InvalidationBatch, InvalidationIntent};
        use studiofs_vfs::coherence::InvalidationAcceptance;

        let (_tmp, vfs, _ctx, queue) = make_test_context("invalidation-snapshot-noop");
        let invalidator = WinfspKernelInvalidator::new(queue.clone());
        let before = vfs.write_path_observability_snapshot().fuse_invalidation;

        assert_eq!(
            invalidator.invalidate_batch(
                &InvalidationBatch {
                    generation: 1,
                    intents: vec![InvalidationIntent::Reset],
                },
                true,
            ),
            InvalidationAcceptance::Unsupported
        );
        let unsupported = vfs.write_path_observability_snapshot().fuse_invalidation;
        assert_eq!(unsupported.snapshot_generation, before.snapshot_generation);
        assert_eq!(queue.delivery_snapshot().unsupported_batches, 1);

        let batch = |generation| InvalidationBatch {
            generation,
            intents: vec![InvalidationIntent::Attributes { ino: ROOT_INO }],
        };
        assert_eq!(
            invalidator.invalidate_batch(&batch(2), true),
            InvalidationAcceptance::Queued
        );
        let queued = vfs.write_path_observability_snapshot().fuse_invalidation;
        assert_eq!(queued.queue_depth, 1);
        assert_eq!(queued.coalesced, 0);
        assert!(queued.snapshot_generation > unsupported.snapshot_generation);

        assert_eq!(
            invalidator.invalidate_batch(&batch(3), true),
            InvalidationAcceptance::Queued
        );
        let coalesced = vfs.write_path_observability_snapshot().fuse_invalidation;
        assert_eq!(coalesced.queue_depth, 1);
        assert_eq!(coalesced.coalesced, 1);
        assert!(coalesced.snapshot_generation > queued.snapshot_generation);
        assert_eq!(queue.delivery_snapshot().queued_generation, Some(3));
    }

    #[test]
    fn should_notify_deduplicates_a_large_invalidation_burst() {
        let (_tmp, vfs, ctx, queue) = make_test_context("notify_burst");
        let file = vfs
            .create(ROOT_INO, b"burst.txt", 0, 0, 0o644)
            .expect("create burst file");
        let invalidator = WinfspKernelInvalidator::new(queue.clone());

        for _ in 0..4096 {
            invalidator.inval_inode(file.ino);
        }

        let notifications = <StudioFsContext as winfsp::notify::NotifyingFileSystemContext<
            PreparedWinfspNotifications,
        >>::should_notify(&ctx)
        .expect("prepare burst notification");

        assert_eq!(notifications.len(), 1);
        assert_eq!(notifications[0].ino, file.ino);
        assert!(queue.is_empty());
    }

    #[test]
    fn ino_to_windows_path_resolves_nested_entries() {
        let (_tmp, vfs, _ctx, _queue) = make_test_context("nested_path");

        let dir = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).expect("mkdir");
        let file = vfs
            .create(dir.ino, b"child.txt", 0, 0, 0o644)
            .expect("create");

        assert_eq!(ino_to_windows_path(&vfs, ROOT_INO), Some("\\".to_string()));
        assert_eq!(
            ino_to_windows_path(&vfs, dir.ino),
            Some("\\parent".to_string())
        );
        assert_eq!(
            ino_to_windows_path(&vfs, file.ino),
            Some("\\parent\\child.txt".to_string())
        );
    }

    #[test]
    fn ino_to_windows_path_returns_none_after_unlink() {
        let (_tmp, vfs, _ctx, _queue) = make_test_context("deleted_path");

        let file = vfs
            .create(ROOT_INO, b"gone.txt", 0, 0, 0o644)
            .expect("create");
        assert_eq!(
            ino_to_windows_path(&vfs, file.ino),
            Some("\\gone.txt".to_string())
        );

        vfs.unlink(ROOT_INO, b"gone.txt").expect("unlink");
        assert_eq!(ino_to_windows_path(&vfs, file.ino), None);
    }

    #[test]
    fn deleted_path_notification_keeps_path_after_unlink() {
        let (_tmp, vfs, ctx, queue) = make_test_context("deleted_path_notification");
        let file = vfs
            .create(ROOT_INO, b"gone.txt", 0, 0, 0o644)
            .expect("create");

        queue.push_deleted_path(file.ino, "\\gone.txt".to_string(), FileType::RegularFile);
        vfs.unlink(ROOT_INO, b"gone.txt").expect("unlink");

        let notifications = ctx
            .should_notify()
            .expect("pending deleted-path notification");
        assert_eq!(notifications.len(), 1);
        assert_eq!(notifications[0].path, "\\gone.txt");
        assert_eq!(notifications[0].info.action, FILE_ACTION_REMOVED);
        assert!(
            !queue.wait_for_quiescence(Duration::from_millis(1)),
            "a prepared notification must remain in flight until it is published"
        );
        drop(notifications);
        assert!(
            !queue.wait_for_quiescence(Duration::from_millis(1)),
            "an unpublished notification must remain queued for retry"
        );
        assert_eq!(queue.drain(), vec![file.ino]);
        assert!(queue.wait_for_quiescence(Duration::from_secs(1)));
    }

    #[test]
    fn semantic_unlinked_writer_retains_old_path_until_release() {
        use studiofs_meta::coherence::{InvalidationBatch, InvalidationIntent};
        use studiofs_vfs::coherence::InvalidationAcceptance;
        let (_tmp, vfs, ctx, queue) = make_test_context("semantic-unlinked-writer");
        let file = vfs.create(ROOT_INO, b"old", 0, 0, 0o644).expect("create");
        let fh = vfs
            .open_file(file.ino, OpenFlags::RDWR, false)
            .expect("writer");
        vfs.unlink(ROOT_INO, b"old").expect("unlink");
        let invalidator = WinfspKernelInvalidator::new(queue.clone());
        let batch = InvalidationBatch {
            generation: 8,
            intents: vec![InvalidationIntent::Entry {
                parent: ROOT_INO,
                name: b"old".to_vec(),
                ancestors: Some(vec![]),
                ino: Some(file.ino),
            }],
        };
        assert_eq!(
            invalidator.invalidate_batch(&batch, true),
            InvalidationAcceptance::Failed
        );
        assert_eq!(invalidator.invalidation_delivery_failure_count(), 0);
        assert_eq!(queue.delivery_snapshot().queued_generation, None);
        assert!(ctx.should_notify().is_none());
        assert!(!queue.is_empty());
        assert_eq!(invalidator.invalidation_delivery_failure_count(), 0);
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(fh).await }
        })
        .expect("release");
        assert_eq!(
            invalidator.invalidate_batch(&batch, true),
            InvalidationAcceptance::Queued
        );
        assert_eq!(queue.delivery_snapshot().queued_generation, Some(8));
        let prepared = ctx.should_notify().expect("old path retained for release");
        assert_eq!(prepared.len(), 1);
        assert_eq!(prepared[0].ino, file.ino);
        assert_eq!(prepared[0].path, r"\old");
        assert_eq!(prepared[0].info.action, FILE_ACTION_REMOVED);
    }

    #[test]
    fn semantic_entry_retains_precommit_path_after_parent_rename() {
        use studiofs_meta::coherence::{InvalidationBatch, InvalidationIntent};
        use studiofs_vfs::coherence::InvalidationAcceptance;
        let (_tmp, vfs, ctx, queue) = make_test_context("semantic-parent-rename");
        let dir = vfs.mkdir(ROOT_INO, b"old", 0, 0, 0o755).expect("directory");
        vfs.create(dir.ino, b"child", 0, 0, 0o644).expect("child");
        vfs.rename(ROOT_INO, b"old", ROOT_INO, b"new", true)
            .expect("rename");
        let invalidator = WinfspKernelInvalidator::new(queue.clone());
        assert_eq!(
            invalidator.invalidate_batch(
                &InvalidationBatch {
                    generation: 8,
                    intents: vec![InvalidationIntent::Entry {
                        parent: dir.ino,
                        name: b"child".to_vec(),
                        ino: None,
                        ancestors: Some(vec![b"old".to_vec()])
                    },]
                },
                true
            ),
            InvalidationAcceptance::Queued
        );
        let prepared = ctx.should_notify().expect("historical and current names");
        assert_eq!(prepared.len(), 2);
        assert_eq!(prepared[0].path, r"\old\child");
        assert_eq!(prepared[0].info.action, FILE_ACTION_REMOVED);
        assert_eq!(prepared[1].path, r"\new\child");
        assert_eq!(prepared[1].info.action, FILE_ACTION_MODIFIED);
    }

    #[test]
    fn semantic_entry_retains_precommit_path_after_parent_delete() {
        use studiofs_meta::coherence::{InvalidationBatch, InvalidationIntent};
        use studiofs_vfs::coherence::InvalidationAcceptance;
        let (_tmp, _vfs, ctx, queue) = make_test_context("semantic-parent-delete");
        let invalidator = WinfspKernelInvalidator::new(queue.clone());
        assert_eq!(
            invalidator.invalidate_batch(
                &InvalidationBatch {
                    generation: 8,
                    intents: vec![InvalidationIntent::Entry {
                        parent: u64::MAX,
                        name: b"child".to_vec(),
                        ino: None,
                        ancestors: Some(vec![b"deleted".to_vec()])
                    },]
                },
                true
            ),
            InvalidationAcceptance::Queued
        );
        let prepared = ctx.should_notify().expect("historical name");
        assert_eq!(prepared.len(), 1);
        assert_eq!(prepared[0].path, r"\deleted\child");
        assert_eq!(prepared[0].info.action, FILE_ACTION_REMOVED);
    }

    #[test]
    fn semantic_partial_generation_does_not_advance_queued_generation() {
        use studiofs_meta::coherence::{InvalidationBatch, InvalidationIntent};
        use studiofs_vfs::coherence::InvalidationAcceptance;
        let (_tmp, _vfs, _ctx, queue) = make_test_context("semantic-partial-generation");
        let invalidator = WinfspKernelInvalidator::new(queue.clone());
        assert_eq!(
            invalidator.invalidate_batch(
                &InvalidationBatch {
                    generation: 42,
                    intents: vec![InvalidationIntent::Entry {
                        parent: ROOT_INO,
                        name: b"gone".to_vec(),
                        ino: None,
                        ancestors: None,
                    },]
                },
                false
            ),
            InvalidationAcceptance::Queued
        );
        assert_eq!(queue.delivery_snapshot().queued_generation, None);
        assert_eq!(queue.drain(), vec![0]);
    }

    #[test]
    fn semantic_entry_defers_native_purge_for_local_writer() {
        use studiofs_meta::coherence::{InvalidationBatch, InvalidationIntent};
        use studiofs_vfs::coherence::InvalidationAcceptance;
        let (_tmp, vfs, _ctx, queue) = make_test_context("semantic-writer");
        let file = vfs
            .create(ROOT_INO, b"writing", 0, 0, 0o644)
            .expect("create");
        let _fh = vfs
            .open_file(file.ino, OpenFlags::RDWR, false)
            .expect("writer");
        let invalidator = WinfspKernelInvalidator::new(queue.clone());
        assert_eq!(
            invalidator.invalidate_batch(
                &InvalidationBatch {
                    generation: 4,
                    intents: vec![
                        InvalidationIntent::Entry {
                            parent: ROOT_INO,
                            name: b"writing".to_vec(),
                            ino: None,
                            ancestors: None,
                        },
                        InvalidationIntent::Attributes { ino: file.ino },
                    ]
                },
                true
            ),
            InvalidationAcceptance::Failed
        );
        assert_eq!(queue.drain(), vec![file.ino, file.ino]);
        assert_eq!(queue.delivery_snapshot().deferred_notifications, 2);
    }

    #[test]
    fn semantic_notification_rechecks_writer_after_enqueue() {
        use studiofs_meta::coherence::{InvalidationBatch, InvalidationIntent};
        use studiofs_vfs::coherence::InvalidationAcceptance;
        let (_tmp, vfs, ctx, queue) = make_test_context("semantic-late-writer");
        let file = vfs
            .create(ROOT_INO, b"writing", 0, 0, 0o644)
            .expect("create");
        let invalidator = WinfspKernelInvalidator::new(queue.clone());
        assert_eq!(
            invalidator.invalidate_batch(
                &InvalidationBatch {
                    generation: 4,
                    intents: vec![InvalidationIntent::Entry {
                        parent: ROOT_INO,
                        name: b"writing".to_vec(),
                        ino: None,
                        ancestors: None,
                    },]
                },
                true
            ),
            InvalidationAcceptance::Queued
        );
        let pending_since = queue
            .pending_since_for_test()
            .expect("queued notification should have an age");
        let _fh = vfs
            .open_file(file.ino, OpenFlags::RDWR, false)
            .expect("writer");
        assert!(ctx.should_notify().is_none());
        assert_eq!(queue.pending_since_for_test(), Some(pending_since));
        assert_eq!(queue.delivery_snapshot().deferred_notifications, 1);
        assert_eq!(queue.delivery_snapshot().delivered_generation, None);
    }

    #[test]
    fn semantic_content_covers_hardlink_aliases_with_distinct_filters() {
        use studiofs_meta::coherence::{InvalidationBatch, InvalidationIntent};
        use studiofs_vfs::coherence::InvalidationAcceptance;
        let (_tmp, vfs, ctx, queue) = make_test_context("semantic-hardlinks");
        let file = vfs.create(ROOT_INO, b"first", 0, 0, 0o644).expect("create");
        let dir = vfs
            .mkdir(ROOT_INO, b"nested", 0, 0, 0o755)
            .expect("directory");
        vfs.link(file.ino, dir.ino, b"second").expect("alias");
        let invalidator = WinfspKernelInvalidator::new(queue.clone());
        assert_eq!(
            invalidator.invalidate_batch(
                &InvalidationBatch {
                    generation: 1,
                    intents: vec![
                        InvalidationIntent::Entry {
                            parent: ROOT_INO,
                            name: b"first".to_vec(),
                            ancestors: Some(vec![]),
                            ino: Some(file.ino),
                        },
                        InvalidationIntent::Entry {
                            parent: dir.ino,
                            name: b"second".to_vec(),
                            ancestors: Some(vec![b"nested".to_vec()]),
                            ino: Some(file.ino),
                        },
                        InvalidationIntent::Attributes { ino: file.ino },
                        InvalidationIntent::Content { ino: file.ino },
                    ]
                },
                true
            ),
            InvalidationAcceptance::Queued
        );
        let prepared = ctx.should_notify().expect("aliases prepared");
        assert_eq!(prepared.len(), 6);
        for path in [r"\first", r"\nested\second"] {
            assert!(
                prepared.iter().any(|event| event.path == path
                    && event.info.filter == FILE_NOTIFY_CHANGE_ATTRIBUTES)
            );
            assert!(prepared.iter().any(|event| event.path == path
                && event.info.filter == FILE_NOTIFY_CHANGE_SIZE | FILE_NOTIFY_CHANGE_LAST_WRITE));
        }
    }

    #[test]
    fn semantic_deleted_inode_notifies_old_name_with_complete_coverage() {
        use studiofs_meta::coherence::{InvalidationBatch, InvalidationIntent};
        use studiofs_vfs::coherence::InvalidationAcceptance;
        let (_tmp, _vfs, ctx, queue) = make_test_context("semantic-deleted-inode");
        let invalidator = WinfspKernelInvalidator::new(queue.clone());
        // WinFSP caches by path: a removed inode has no current path left, and
        // its old name is purged by the entry notification below.
        assert_eq!(
            invalidator.invalidate_batch(
                &InvalidationBatch {
                    generation: 3,
                    intents: vec![
                        InvalidationIntent::Attributes { ino: u64::MAX },
                        InvalidationIntent::Content { ino: u64::MAX },
                        InvalidationIntent::Entry {
                            parent: ROOT_INO,
                            name: b"old".to_vec(),
                            ino: None,
                            ancestors: None,
                        },
                    ]
                },
                true
            ),
            InvalidationAcceptance::Queued
        );
        let prepared = ctx
            .should_notify()
            .expect("old name must survive absent attributes");
        assert_eq!(prepared.len(), 1);
        assert_eq!(prepared[0].path, r"\old");
        assert_eq!(prepared[0].info.action, FILE_ACTION_REMOVED);
        let status = queue.delivery_snapshot();
        assert_eq!(status.queued_generation, Some(3));
        assert_eq!(status.failed_batches, 0);
    }

    #[test]
    fn removed_inode_notification_is_not_a_delivery_failure() {
        let (_tmp, vfs, ctx, queue) = make_test_context("notify-removed-inode");
        let kept = vfs
            .create(ROOT_INO, b"kept.txt", 0, 0, 0o644)
            .expect("create kept");
        let removed = vfs
            .create(ROOT_INO, b"removed.txt", 0, 0, 0o644)
            .expect("create removed");
        vfs.unlink(ROOT_INO, b"removed.txt")
            .expect("unlink removed");
        queue.extend([removed.ino, kept.ino]);

        let prepared = ctx.should_notify().expect("existing inode is notified");
        assert_eq!(
            prepared
                .iter()
                .map(|notification| notification.path.as_str())
                .collect::<Vec<_>>(),
            vec![r"\kept.txt"]
        );
        drop(prepared);
        assert_eq!(queue.delivery_snapshot().failed_notifications, 0);
    }

    #[test]
    fn semantic_unresolved_parent_reports_partial_coverage() {
        use studiofs_meta::coherence::{InvalidationBatch, InvalidationIntent};
        use studiofs_vfs::coherence::InvalidationAcceptance;
        let (_tmp, vfs, ctx, queue) = make_test_context("semantic-unresolved");
        let file = vfs
            .create(ROOT_INO, b"writer", 0, 0, 0o644)
            .expect("create writer");
        let fh = vfs
            .open_file(file.ino, OpenFlags::RDWR, false)
            .expect("open writer");
        let invalidator = WinfspKernelInvalidator::new(queue.clone());
        assert_eq!(
            invalidator.invalidate_batch(
                &InvalidationBatch {
                    generation: 1,
                    intents: vec![
                        InvalidationIntent::Content { ino: file.ino },
                        InvalidationIntent::Entry {
                            parent: ROOT_INO,
                            name: b"valid".to_vec(),
                            ino: None,
                            ancestors: None,
                        },
                        InvalidationIntent::Entry {
                            parent: u64::MAX,
                            name: b"unresolved".to_vec(),
                            ino: None,
                            ancestors: None,
                        },
                    ]
                },
                true
            ),
            InvalidationAcceptance::Failed
        );
        assert_eq!(queue.drain(), vec![0, file.ino]);
        assert_eq!(queue.delivery_snapshot().failed_batches, 1);
        assert_eq!(invalidator.invalidation_delivery_failure_count(), 1);
        assert_eq!(queue.delivery_snapshot().queued_generation, None);
        ctx.spawn_wait({
            let vfs = vfs.clone();
            async move { vfs.release_fh(fh).await }
        })
        .expect("release writer");
    }

    #[test]
    fn semantic_entries_preserve_removed_and_new_names() {
        use studiofs_meta::coherence::{InvalidationBatch, InvalidationIntent};
        use studiofs_vfs::coherence::InvalidationAcceptance;
        let (_tmp, vfs, ctx, queue) = make_test_context("semantic-entry-names");
        vfs.create(ROOT_INO, b"new.txt", 0, 0, 0o644)
            .expect("new file");
        let invalidator = WinfspKernelInvalidator::new(queue.clone());
        assert_eq!(
            invalidator.invalidate_batch(
                &InvalidationBatch {
                    generation: 7,
                    intents: vec![
                        InvalidationIntent::Entry {
                            parent: ROOT_INO,
                            name: b"old.txt".to_vec(),
                            ino: None,
                            ancestors: None,
                        },
                        InvalidationIntent::Entry {
                            parent: ROOT_INO,
                            name: b"new.txt".to_vec(),
                            ino: None,
                            ancestors: None,
                        },
                    ],
                },
                true
            ),
            InvalidationAcceptance::Queued
        );
        let prepared = ctx.should_notify().expect("entries queued");
        assert_eq!(prepared.len(), 2);
        assert_eq!(prepared[0].path, r"\old.txt");
        assert_eq!(prepared[0].info.action, FILE_ACTION_REMOVED);
        assert_eq!(prepared[1].path, r"\new.txt");
        let status = queue.delivery_snapshot();
        assert_eq!(status.queued_generation, Some(7));
        assert_eq!(status.delivered_generation, None);
    }

    #[test]
    fn semantic_batch_rejects_full_closed_and_reset_without_waiting() {
        use studiofs_meta::coherence::{InvalidationBatch, InvalidationIntent};
        use studiofs_vfs::coherence::InvalidationAcceptance;
        let (_tmp, _vfs, _ctx, queue) = make_test_context("semantic-full");
        let invalidator = WinfspKernelInvalidator::new(queue.clone());
        let entry = InvalidationBatch {
            generation: 1,
            intents: vec![InvalidationIntent::Entry {
                parent: ROOT_INO,
                name: b"gone".to_vec(),
                ino: None,
                ancestors: None,
            }],
        };
        queue.extend(0..super::invalidation::WINFSP_INVALIDATION_QUEUE_CAPACITY as u64);
        assert_eq!(
            invalidator.invalidate_batch(&entry, true),
            InvalidationAcceptance::Failed
        );
        queue.drain();
        assert_eq!(
            invalidator.invalidate_batch(
                &InvalidationBatch {
                    generation: 2,
                    intents: vec![InvalidationIntent::Reset]
                },
                true
            ),
            InvalidationAcceptance::Unsupported
        );
        queue.close();
        assert_eq!(
            invalidator.invalidate_batch(&entry, true),
            InvalidationAcceptance::Failed
        );
        assert_eq!(queue.delivery_snapshot().delivered_generation, None);
    }

    #[test]
    fn notification_retry_keeps_oldest_age_when_new_work_arrives_in_flight() {
        for same_path in [false, true] {
            let (_tmp, _vfs, ctx, queue) = make_test_context("notify-retry-oldest-age");
            queue.push_deleted_path(42, r"\old".to_string(), FileType::RegularFile);
            let oldest = std::time::Instant::now() - Duration::from_secs(60);
            queue.set_pending_since_for_test(oldest);
            let prepared = ctx.should_notify().expect("prepare oldest notification");
            let (ino, path) = if same_path {
                (42, r"\old")
            } else {
                (43, r"\new")
            };
            queue.push_deleted_path(ino, path.to_string(), FileType::RegularFile);
            assert!(queue.pending_since_for_test().expect("new pending age") > oldest);

            drop(prepared);

            assert_eq!(
                queue.pending_since_for_test(),
                Some(oldest),
                "retry must retain the oldest age even when new work already occupies the queue"
            );
        }
    }

    #[test]
    fn deleted_paths_for_same_inode_survive_coalescing_and_retry() {
        let (_tmp, _vfs, ctx, queue) = make_test_context("notify-distinct-paths");
        queue.push_deleted_path(42, r"\old.txt".to_string(), FileType::RegularFile);
        queue.push_deleted_path(42, r"\new.txt".to_string(), FileType::RegularFile);
        let prepared = ctx.should_notify().expect("both paths queued");
        assert_eq!(prepared.len(), 2);
        assert_eq!(prepared[0].path, r"\old.txt");
        assert_eq!(prepared[1].path, r"\new.txt");
        drop(prepared);
        let retry = ctx.should_notify().expect("both paths retried");
        assert_eq!(retry.len(), 2);
        assert_eq!(retry[0].path, r"\old.txt");
        assert_eq!(retry[1].path, r"\new.txt");
    }

    #[test]
    fn unpublished_retry_reports_capacity_failure_without_blocking_consumer() {
        let (_tmp, _vfs, ctx, queue) = make_test_context("notify-retry-capacity");
        queue.push_deleted_path(42, r"\old".to_string(), FileType::RegularFile);
        let prepared = ctx.should_notify().expect("prepare");
        queue.extend(0..super::invalidation::WINFSP_INVALIDATION_QUEUE_CAPACITY as u64);
        drop(prepared);
        let status = queue.delivery_snapshot();
        assert_eq!(status.retried_batches, 1);
        assert_eq!(status.failed_notifications, 1);
        assert_eq!(status.delivered_generation, None);
    }

    #[test]
    fn unsubmitted_notification_batch_is_requeued_for_retry() {
        let (_tmp, vfs, ctx, queue) = make_test_context("notify_retry");
        assert!(wait_until(Duration::from_secs(1), || vfs.coherence_allows_os_cache()));
        let initial_budget = vfs.coherence_health_snapshot().budget;
        let file = vfs
            .create(ROOT_INO, b"retry-gone.txt", 0, 0, 0o644)
            .expect("create");

        queue.push_deleted_path(
            file.ino,
            r"\retry-gone.txt".to_string(),
            FileType::RegularFile,
        );
        vfs.unlink(ROOT_INO, b"retry-gone.txt")
            .expect("remove inode before notification retry");
        let prepared = ctx.should_notify().expect("pending notification batch");
        assert_eq!(prepared.len(), 1);
        assert_eq!(prepared[0].path, r"\retry-gone.txt");
        assert_eq!(prepared[0].info.action, FILE_ACTION_REMOVED);
        drop(prepared);
        assert!(queue.pending_delivery_age_ms().is_some());
        let invalidator = WinfspKernelInvalidator::new(queue.clone());
        assert_eq!(
            invalidator.invalidation_delivery_failure_count(),
            0,
            "a removed-path NotifyBegin retry is still queued work, not a failed delivery"
        );

        let mut retry = ctx
            .should_notify()
            .expect("unsubmitted removed-path batch should be retried");
        assert_eq!(retry.len(), 1);
        assert_eq!(retry[0].path, r"\retry-gone.txt");
        assert_eq!(retry[0].info.action, FILE_ACTION_REMOVED);
        retry.mark_published();
        drop(retry);
        assert_eq!(queue.pending_delivery_age_ms(), None);
        assert_eq!(invalidator.invalidation_delivery_failure_count(), 0);
        assert!(vfs.coherence_allows_os_cache());
        assert_eq!(vfs.coherence_health_snapshot().budget, initial_budget);
        assert!(queue.wait_for_quiescence(Duration::from_secs(1)));
    }

    #[test]
    fn notify_filter_matches_inode_kind() {
        assert_eq!(
            notify_filter_for_kind(studiofs_meta::FileType::Directory),
            FILE_NOTIFY_CHANGE_DIR_NAME | FILE_NOTIFY_CHANGE_ATTRIBUTES
        );
        assert_eq!(
            notify_filter_for_kind(studiofs_meta::FileType::RegularFile),
            FILE_NOTIFY_CHANGE_FILE_NAME
                | FILE_NOTIFY_CHANGE_SIZE
                | FILE_NOTIFY_CHANGE_ATTRIBUTES
                | FILE_NOTIFY_CHANGE_LAST_WRITE
        );
    }

    #[test]
    fn build_notify_info_uses_counted_utf16_without_nul() {
        use winfsp::filesystem::WideNameInfo;
        let path = "\\file-🦀.txt";
        let info = build_notify_info(path, FileType::RegularFile).expect("notify info");
        let mut buffer = [0; 128];
        let mut cursor = 0;
        assert!(info.append_to_buffer(&mut buffer, &mut cursor));
        let size_offset = std::mem::offset_of!(winfsp_sys::FSP_FSCTL_NOTIFY_INFO, Size);
        let size_bytes: [u8; 4] = buffer[size_offset..size_offset + 4].try_into().unwrap();
        let size = u32::from_le_bytes(size_bytes) as usize;
        let name_offset = std::mem::offset_of!(winfsp_sys::FSP_FSCTL_NOTIFY_INFO, FileNameBuf);
        let expected: Vec<_> = path.encode_utf16().flat_map(u16::to_le_bytes).collect();
        assert_eq!(&buffer[name_offset..size], expected);
    }

    #[test]
    fn build_notify_info_rejects_overlong_paths() {
        let info = build_notify_info("\\short.txt", studiofs_meta::FileType::RegularFile)
            .expect("notify info");
        assert_eq!(info.action, FILE_ACTION_MODIFIED);
        assert_eq!(
            info.filter,
            FILE_NOTIFY_CHANGE_FILE_NAME
                | FILE_NOTIFY_CHANGE_SIZE
                | FILE_NOTIFY_CHANGE_ATTRIBUTES
                | FILE_NOTIFY_CHANGE_LAST_WRITE
        );

        let overlong = format!("\\{}", "a".repeat(1024));
        assert!(
            build_notify_info(&overlong, studiofs_meta::FileType::RegularFile).is_none(),
            "WinFSP notify helper should skip overlong paths"
        );
    }

    #[test]
    fn build_notify_info_rejects_embedded_nul() {
        assert!(build_notify_info("\\bad\0name", studiofs_meta::FileType::RegularFile).is_none());
    }

    fn foreign_exclusive_lock(ino: Ino) -> FileLockLease {
        FileLockLease {
            ino,
            kind: HardLockKind::Exclusive,
            generation: 1,
            lease_expires_at_unix_ms: i64::MAX,
            exclusive_owner: Some("client-slot:foreign".to_string()),
            shared_owners: BTreeSet::new(),
        }
    }

    fn empty_open_file_info() -> winfsp::filesystem::OpenFileInfo {
        // SAFETY: WinFSP populates this output struct before the tests inspect it.
        unsafe { std::mem::zeroed() }
    }

    #[test]
    fn winfsp_open_blocks_write_access_but_keeps_read_access_under_foreign_hard_lock() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("foreign-lock-open");
        let attr = vfs
            .create(ROOT_INO, b"locked.txt", 0, 0, 0o644)
            .expect("create file");
        vfs.set_known_file_lock_for_test(attr.ino, Some(foreign_exclusive_lock(attr.ino)));

        let path = U16CString::from_str("\\locked.txt").expect("utf16 path");

        let mut read_info = empty_open_file_info();
        let read_handle = <StudioFsContext as FileSystemContext>::open(
            &ctx,
            path.as_ucstr(),
            0,
            FILE_READ_DATA_ACCESS,
            &mut read_info,
        )
        .expect("read-only peer open should still succeed");
        assert_eq!(read_handle.open_flags.bits(), OpenFlags::RDONLY.bits());

        let mut write_info = empty_open_file_info();
        let err = match <StudioFsContext as FileSystemContext>::open(
            &ctx,
            path.as_ucstr(),
            0,
            FILE_GENERIC_WRITE_ACCESS,
            &mut write_info,
        ) {
            Ok(_) => panic!("write-capable peer open should block under a foreign hard lock"),
            Err(err) => err,
        };
        assert_eq!(err.to_ntstatus(), super::STATUS_UNSUCCESSFUL.0);
    }

    #[test]
    fn winfsp_set_file_size_honors_grandfathered_writer_handle_after_lock_arrives() {
        let (_tmp, vfs, ctx, _queue) = make_test_context("foreign-lock-grandfather");
        let attr = vfs
            .create(ROOT_INO, b"grow.txt", 0, 0, 0o644)
            .expect("create file");
        let path = U16CString::from_str("\\grow.txt").expect("utf16 path");
        let mut open_info = empty_open_file_info();
        let handle = <StudioFsContext as FileSystemContext>::open(
            &ctx,
            path.as_ucstr(),
            0,
            FILE_GENERIC_WRITE_ACCESS,
            &mut open_info,
        )
        .expect("open writer before lock becomes known");

        vfs.set_known_file_lock_for_test(attr.ino, Some(foreign_exclusive_lock(attr.ino)));

        let mut file_info = winfsp::filesystem::FileInfo::default();
        <StudioFsContext as FileSystemContext>::set_file_size(
            &ctx,
            &handle,
            4,
            false,
            &mut file_info,
        )
        .expect("pre-lock writer handle should still be allowed to finish size changes");

        assert_eq!(vfs.getattr(attr.ino).expect("getattr").size, 4);
    }
}
