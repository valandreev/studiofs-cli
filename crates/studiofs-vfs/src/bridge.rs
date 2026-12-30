use std::io::ErrorKind;

use studiofs_cache::local::LocalPayloadBackendError;
use studiofs_cache::upload_stage::UploadStageStoreError;
use studiofs_data::store::DataError;
use studiofs_meta::{InodeAttr, MetaError};

use crate::{VfsError, fetch::FetchError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Categories of VFS-facing errors mapped from internal `VfsError` values.
pub enum BridgeVfsErrorKind {
    /// Target pathname or inode was not found.
    NotFound,
    /// Operation failed because the resource already exists.
    AlreadyExists,
    /// Path component expected a directory but found a non-directory.
    NotDirectory,
    /// Operation expects a non-directory but found a directory.
    IsDirectory,
    /// Directory was expected to be empty but contained entries.
    DirectoryNotEmpty,
    /// The mounted volume does not appear to be recognized/initialized.
    UnrecognizedVolume,
    /// xattr value exceeds the platform or bridge limit.
    XattrValueTooLarge,
    /// Input arguments or values were malformed or invalid.
    InvalidInput,
    /// A path component exceeds the maximum name length.
    NameTooLong,
    /// The requested filesystem operation is not supported.
    OperationNotSupported,
    /// Link or rename crosses incompatible classes (`EXDEV`).
    CrossDevice,
    /// Access was denied for the requested operation.
    PermissionDenied,
    /// The filesystem does not permit mutations.
    ReadOnlyFilesystem,
    /// Metadata persistence is degraded and new mutations are blocked.
    MetadataPersistenceDegraded,
    /// The operation can be retried.
    Retryable,
    /// The operation exceeded a timeout.
    TimedOut,
    /// Metadata storage requires repair before requests can proceed.
    RepairRequired,
    /// The remote service or captured external root is unavailable.
    RemoteUnavailable,
    /// A file or directory exceeds the supported size.
    FileTooLarge,
    /// Insufficient resources are available to satisfy the request.
    InsufficientResources,
    /// Local storage capacity is exhausted.
    StorageFull,
    /// Persistent corruption was detected in metadata, data, or payload.
    DataCorruption,
    /// Internal runtime failure interrupted request processing.
    CriticalRuntimeFailure,
    /// General fallback category for unmapped or unexpected failures.
    GenericFailure,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Bridge-facing normalized inode times in Unix nanoseconds.
pub struct BridgeAttrTimes {
    /// Last access time as Unix nanoseconds.
    pub atime_unix_nanos: u64,
    /// Last modification time as Unix nanoseconds.
    pub mtime_unix_nanos: u64,
    /// Last metadata change time as Unix nanoseconds.
    pub ctime_unix_nanos: u64,
    /// Effective creation time as Unix nanoseconds.
    pub creation_time_unix_nanos: u64,
}

/// Maps an internal [`VfsError`] to a bridge error kind.
pub fn classify_vfs_error(error: &VfsError) -> BridgeVfsErrorKind {
    match error {
        VfsError::Meta(meta_error) => classify_meta_error(meta_error),
        VfsError::Io(error) if error.kind() == ErrorKind::NotConnected => {
            BridgeVfsErrorKind::RemoteUnavailable
        }
        VfsError::Io(io_error) => classify_storage_io_error(io_error),
        VfsError::Join(_) | VfsError::ShutdownJoin(_) => BridgeVfsErrorKind::CriticalRuntimeFailure,
        // Terminal local durability failure; do not expose it as a retryable timeout.
        VfsError::ShutdownMetadataTimeout(_) => BridgeVfsErrorKind::GenericFailure,
        VfsError::Object(_) | VfsError::BlockNotFound(_, _) => BridgeVfsErrorKind::DataCorruption,
        VfsError::MetadataPersistenceDegraded => BridgeVfsErrorKind::MetadataPersistenceDegraded,
        VfsError::LocalPayload(local_error) => classify_local_payload_error(local_error),
        VfsError::UploadStage(UploadStageStoreError::Io(io_error)) => {
            classify_storage_io_error(io_error)
        }
        VfsError::WouldBlock | VfsError::RemoteContentPending => BridgeVfsErrorKind::Retryable,
        VfsError::OperationNotSupported => BridgeVfsErrorKind::OperationNotSupported,
        VfsError::ReservedXattr => BridgeVfsErrorKind::PermissionDenied,
        VfsError::CrossDevice => BridgeVfsErrorKind::CrossDevice,
        VfsError::InvalidName(_) => BridgeVfsErrorKind::InvalidInput,
        VfsError::NameTooLong(_) => BridgeVfsErrorKind::NameTooLong,
        VfsError::Fetch(fetch_error) => classify_fetch_error(fetch_error),
        _ => BridgeVfsErrorKind::GenericFailure,
    }
}

fn has_storage_full_source(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |error| error.source()).any(|error| {
        error
            .downcast_ref::<std::io::Error>()
            .is_some_and(|error| error.kind() == ErrorKind::StorageFull)
            || matches!(
                error.downcast_ref::<LocalPayloadBackendError>(),
                Some(LocalPayloadBackendError::CapacityExhausted { .. })
            )
    })
}

fn classify_local_payload_error(error: &LocalPayloadBackendError) -> BridgeVfsErrorKind {
    match error {
        LocalPayloadBackendError::Io(io_error) => classify_storage_io_error(io_error),
        LocalPayloadBackendError::CapacityExhausted { .. } => BridgeVfsErrorKind::StorageFull,
        LocalPayloadBackendError::Other(source) => {
            if has_storage_full_source(source.as_ref()) {
                BridgeVfsErrorKind::StorageFull
            } else {
                BridgeVfsErrorKind::CriticalRuntimeFailure
            }
        }
    }
}

fn classify_storage_io_error(error: &std::io::Error) -> BridgeVfsErrorKind {
    if has_storage_full_source(error) {
        BridgeVfsErrorKind::StorageFull
    } else {
        classify_io_error(error.kind())
    }
}

/// Converts filesystem inode timestamps into bridge normalized nanosecond form.
pub fn normalize_attr_times(attr: &InodeAttr) -> BridgeAttrTimes {
    BridgeAttrTimes {
        atime_unix_nanos: clamp_unix_nanos(attr.atime),
        mtime_unix_nanos: clamp_unix_nanos(attr.mtime),
        ctime_unix_nanos: clamp_unix_nanos(attr.ctime),
        creation_time_unix_nanos: clamp_unix_nanos(attr.effective_crtime()),
    }
}

fn classify_meta_error(error: &MetaError) -> BridgeVfsErrorKind {
    match error {
        MetaError::InodeNotFound(_) | MetaError::EntryNotFound { .. } => {
            BridgeVfsErrorKind::NotFound
        }
        MetaError::EntryExists { .. } => BridgeVfsErrorKind::AlreadyExists,
        MetaError::NotADirectory(_) => BridgeVfsErrorKind::NotDirectory,
        MetaError::IsADirectory(_) => BridgeVfsErrorKind::IsDirectory,
        MetaError::DirNotEmpty(_) => BridgeVfsErrorKind::DirectoryNotEmpty,
        MetaError::NotFormatted => BridgeVfsErrorKind::UnrecognizedVolume,
        MetaError::LifecycleFatal => BridgeVfsErrorKind::RepairRequired,
        MetaError::RepairRequired(_) | MetaError::RedbRepairRequired => {
            BridgeVfsErrorKind::RepairRequired
        }
        MetaError::RemoteUnavailable(_) => BridgeVfsErrorKind::RemoteUnavailable,
        MetaError::Timeout(_) | MetaError::CatchUpDeadlineExceeded => BridgeVfsErrorKind::TimedOut,
        MetaError::CatchUpCancelled => BridgeVfsErrorKind::Retryable,
        MetaError::NonContiguousRegularFileGraph { .. } => BridgeVfsErrorKind::DataCorruption,
        MetaError::XattrValueTooLarge { .. } => BridgeVfsErrorKind::XattrValueTooLarge,
        MetaError::AccessDenied { .. } => BridgeVfsErrorKind::PermissionDenied,
        // The replay wrapper only adds context; platform errno follows the cause.
        MetaError::LocalReplayFailed { source, .. } => classify_meta_error(source),
        _ => BridgeVfsErrorKind::GenericFailure,
    }
}

fn classify_fetch_error(error: &FetchError) -> BridgeVfsErrorKind {
    match error {
        FetchError::NotFound { .. } => BridgeVfsErrorKind::DataCorruption,
        FetchError::Exhausted { source, .. } => match source {
            DataError::InvalidRange { .. } => BridgeVfsErrorKind::InvalidInput,
            DataError::Crypto(_) | DataError::InvalidCryptoConfig(_) | DataError::Object(_) => {
                BridgeVfsErrorKind::DataCorruption
            }
            _ => BridgeVfsErrorKind::TimedOut,
        },
        FetchError::PrefetchSkipped => BridgeVfsErrorKind::Retryable,
        FetchError::CorruptFragment { .. } | FetchError::Decode(_) | FetchError::CacheAccess(_) => {
            BridgeVfsErrorKind::DataCorruption
        }
        FetchError::TransitBudgetTooSmall { .. } => BridgeVfsErrorKind::InsufficientResources,
        FetchError::InvalidRange { .. } => BridgeVfsErrorKind::InvalidInput,
    }
}

fn classify_io_error(kind: ErrorKind) -> BridgeVfsErrorKind {
    match kind {
        ErrorKind::FileTooLarge => BridgeVfsErrorKind::FileTooLarge,
        ErrorKind::ReadOnlyFilesystem => BridgeVfsErrorKind::ReadOnlyFilesystem,
        ErrorKind::StorageFull => BridgeVfsErrorKind::StorageFull,
        ErrorKind::NotFound => BridgeVfsErrorKind::NotFound,
        ErrorKind::PermissionDenied => BridgeVfsErrorKind::PermissionDenied,
        ErrorKind::AlreadyExists => BridgeVfsErrorKind::AlreadyExists,
        ErrorKind::WouldBlock => BridgeVfsErrorKind::Retryable,
        ErrorKind::TimedOut => BridgeVfsErrorKind::TimedOut,
        ErrorKind::InvalidInput => BridgeVfsErrorKind::InvalidInput,
        ErrorKind::InvalidData | ErrorKind::UnexpectedEof => BridgeVfsErrorKind::DataCorruption,
        _ => BridgeVfsErrorKind::GenericFailure,
    }
}

fn clamp_unix_nanos(nanos: i64) -> u64 {
    nanos.max(0) as u64
}

#[cfg(test)]
mod tests {
    use std::{
        io::ErrorKind,
        panic,
        sync::{Mutex, OnceLock},
    };

    use super::{
        BridgeAttrTimes, BridgeVfsErrorKind, classify_io_error, classify_vfs_error,
        normalize_attr_times,
    };
    use studiofs_cache::local::LocalPayloadBackendError;
    use studiofs_cache::upload_stage::UploadStageStoreError;
    use studiofs_data::{crypto::CryptoError, object::ObjectError, store::DataError};
    use studiofs_meta::{AccessLevel, EncryptionContractError, InodeAttr, MetaError};

    fn panic_hook_lock() -> &'static Mutex<()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
    }

    fn with_silenced_panic_hook<T>(f: impl FnOnce() -> T) -> T {
        let _lock = panic_hook_lock()
            .lock()
            .expect("panic hook test lock should not be poisoned");
        let previous_hook = panic::take_hook();
        panic::set_hook(Box::new(|_| {}));
        let result = panic::catch_unwind(std::panic::AssertUnwindSafe(f));
        panic::set_hook(previous_hook);
        match result {
            Ok(value) => value,
            Err(payload) => panic::resume_unwind(payload),
        }
    }

    #[test]
    fn classify_vfs_error_maps_meta_variants_to_bridge_categories() {
        let not_found = crate::VfsError::Meta(MetaError::EntryNotFound {
            parent: 1,
            name: "missing".into(),
        });
        assert_eq!(classify_vfs_error(&not_found), BridgeVfsErrorKind::NotFound);
        let io_not_found = crate::VfsError::Io(std::io::Error::from(ErrorKind::NotFound));
        assert_eq!(
            classify_vfs_error(&io_not_found),
            BridgeVfsErrorKind::NotFound
        );

        let exists = crate::VfsError::Meta(MetaError::EntryExists {
            parent: 1,
            name: "dup".into(),
        });
        assert_eq!(
            classify_vfs_error(&exists),
            BridgeVfsErrorKind::AlreadyExists
        );

        let not_dir = crate::VfsError::Meta(MetaError::NotADirectory(7));
        assert_eq!(
            classify_vfs_error(&not_dir),
            BridgeVfsErrorKind::NotDirectory
        );

        let is_dir = crate::VfsError::Meta(MetaError::IsADirectory(7));
        assert_eq!(classify_vfs_error(&is_dir), BridgeVfsErrorKind::IsDirectory);

        let dir_not_empty = crate::VfsError::Meta(MetaError::DirNotEmpty(7));
        assert_eq!(
            classify_vfs_error(&dir_not_empty),
            BridgeVfsErrorKind::DirectoryNotEmpty
        );

        let denied = crate::VfsError::Meta(MetaError::AccessDenied {
            ino: 7,
            principal: "user".into(),
            required: AccessLevel::ReadWrite,
            actual: AccessLevel::ReadOnly,
        });
        assert_eq!(
            classify_vfs_error(&denied),
            BridgeVfsErrorKind::PermissionDenied
        );
    }

    #[test]
    fn storage_full_local_capacity_is_distinct_from_memory_pressure() {
        let error = crate::VfsError::LocalPayload(LocalPayloadBackendError::CapacityExhausted {
            needed: 4,
            free: 0,
        });
        assert_eq!(classify_vfs_error(&error), BridgeVfsErrorKind::StorageFull);
    }

    #[test]
    fn classify_io_error_maps_storage_full() {
        assert_eq!(
            classify_io_error(ErrorKind::StorageFull),
            BridgeVfsErrorKind::StorageFull
        );
    }

    #[test]
    fn classify_vfs_error_preserves_non_local_storage_full_categories() {
        let object = crate::VfsError::Object(ObjectError::Io(std::io::Error::from(
            ErrorKind::StorageFull,
        )));
        assert_eq!(
            classify_vfs_error(&object),
            BridgeVfsErrorKind::DataCorruption
        );

        let fetch_decode = crate::VfsError::Fetch(crate::fetch::FetchError::Decode(
            ObjectError::Io(std::io::Error::from(ErrorKind::StorageFull)),
        ));
        assert_eq!(
            classify_vfs_error(&fetch_decode),
            BridgeVfsErrorKind::DataCorruption
        );
    }

    #[test]
    fn storage_full_io_errors_keep_their_sources() {
        for error in [
            crate::VfsError::Io(std::io::Error::from(ErrorKind::StorageFull)),
            crate::VfsError::LocalPayload(LocalPayloadBackendError::Io(std::io::Error::from(
                ErrorKind::StorageFull,
            ))),
            crate::VfsError::UploadStage(UploadStageStoreError::Io(std::io::Error::from(
                ErrorKind::StorageFull,
            ))),
            crate::VfsError::LocalPayload(LocalPayloadBackendError::Other(Box::new(
                studiofs_cache::runtime::FilePayloadStoreError::Io(std::io::Error::from(
                    ErrorKind::StorageFull,
                )),
            ))),
        ] {
            assert_eq!(classify_vfs_error(&error), BridgeVfsErrorKind::StorageFull);
            let mut source: &(dyn std::error::Error + 'static) = &error;
            while source.downcast_ref::<std::io::Error>().is_none() {
                source = source.source().expect("I/O source must be retained");
            }
            assert_eq!(
                source.downcast_ref::<std::io::Error>().unwrap().kind(),
                ErrorKind::StorageFull,
            );
        }
    }

    #[test]
    fn payload_store_io_conversion_preserves_bridge_error_kinds() {
        for (kind, expected) in [
            (ErrorKind::Other, BridgeVfsErrorKind::GenericFailure),
            (
                ErrorKind::PermissionDenied,
                BridgeVfsErrorKind::PermissionDenied,
            ),
            (ErrorKind::StorageFull, BridgeVfsErrorKind::StorageFull),
        ] {
            let backend_error =
                LocalPayloadBackendError::from(studiofs_cache::runtime::FilePayloadStoreError::Io(
                    std::io::Error::new(kind, "payload operation context"),
                ));
            assert!(
                backend_error
                    .to_string()
                    .contains("payload operation context")
            );
            let error = crate::VfsError::LocalPayload(backend_error);
            assert_eq!(classify_vfs_error(&error), expected);
            let mut source: &(dyn std::error::Error + 'static) = &error;
            while source.downcast_ref::<std::io::Error>().is_none() {
                source = source.source().expect("I/O source must survive conversion");
            }
            assert_eq!(
                source.downcast_ref::<std::io::Error>().unwrap().kind(),
                kind
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn storage_full_native_windows_errors_are_classified() {
        // ERROR_HANDLE_DISK_FULL and ERROR_DISK_FULL.
        for code in [39, 112] {
            let error = crate::VfsError::Io(std::io::Error::from_raw_os_error(code));
            assert_eq!(classify_vfs_error(&error), BridgeVfsErrorKind::StorageFull);
            let crate::VfsError::Io(source) = error else {
                unreachable!();
            };
            assert_eq!(source.raw_os_error(), Some(code));
        }
    }

    #[test]
    fn storage_full_classification_preserves_unrelated_errors() {
        for kind in [
            ErrorKind::OutOfMemory,
            ErrorKind::Other,
            ErrorKind::WriteZero,
        ] {
            let error = crate::VfsError::Io(std::io::Error::from(kind));
            assert_eq!(
                classify_vfs_error(&error),
                BridgeVfsErrorKind::GenericFailure
            );
            let wrapped = crate::VfsError::LocalPayload(LocalPayloadBackendError::Other(Box::new(
                studiofs_cache::runtime::FilePayloadStoreError::Io(std::io::Error::from(kind)),
            )));
            assert_eq!(
                classify_vfs_error(&wrapped),
                BridgeVfsErrorKind::CriticalRuntimeFailure
            );
        }
    }

    #[test]
    fn classify_local_replay_failure_by_its_source() {
        let error = crate::VfsError::Meta(MetaError::LocalReplayFailed {
            operation: "restoring pending serving state",
            start_seq: 1,
            end_seq: 2,
            source: Box::new(MetaError::RemoteUnavailable("unreachable".to_string())),
        });

        assert_eq!(
            classify_vfs_error(&error),
            BridgeVfsErrorKind::RemoteUnavailable
        );
    }

    #[test]
    fn classify_metadata_persistence_degradation_as_io_failure() {
        let degraded = crate::VfsError::MetadataPersistenceDegraded;

        assert_eq!(
            classify_vfs_error(&degraded),
            BridgeVfsErrorKind::MetadataPersistenceDegraded
        );
    }

    #[test]
    fn classify_vfs_error_maps_fetch_variants_to_bridge_categories() {
        let exhausted = crate::VfsError::Fetch(crate::fetch::FetchError::Exhausted {
            attempts: 3,
            source: DataError::Storage("timeout".into()),
        });
        assert_eq!(classify_vfs_error(&exhausted), BridgeVfsErrorKind::TimedOut);

        let crypto_exhausted = crate::VfsError::Fetch(crate::fetch::FetchError::Exhausted {
            attempts: 1,
            source: DataError::Crypto(CryptoError::AuthenticationFailed),
        });
        assert_eq!(
            classify_vfs_error(&crypto_exhausted),
            BridgeVfsErrorKind::DataCorruption
        );

        let config_exhausted = crate::VfsError::Fetch(crate::fetch::FetchError::Exhausted {
            attempts: 1,
            source: DataError::InvalidCryptoConfig(EncryptionContractError::Disabled),
        });
        assert_eq!(
            classify_vfs_error(&config_exhausted),
            BridgeVfsErrorKind::DataCorruption
        );

        let object_exhausted = crate::VfsError::Fetch(crate::fetch::FetchError::Exhausted {
            attempts: 1,
            source: DataError::Object(studiofs_data::object::ObjectError::InvalidMagic),
        });
        assert_eq!(
            classify_vfs_error(&object_exhausted),
            BridgeVfsErrorKind::DataCorruption
        );

        let invalid_caller_range = crate::VfsError::Fetch(crate::fetch::FetchError::InvalidRange {
            object_id: 42,
            start: 5,
            end: 2,
        });
        assert_eq!(
            classify_vfs_error(&invalid_caller_range),
            BridgeVfsErrorKind::InvalidInput
        );

        let invalid_store_range = crate::VfsError::Fetch(crate::fetch::FetchError::Exhausted {
            attempts: 1,
            source: DataError::InvalidRange { start: 0, end: 0 },
        });
        assert_eq!(
            classify_vfs_error(&invalid_store_range),
            BridgeVfsErrorKind::InvalidInput
        );

        let skipped = crate::VfsError::Fetch(crate::fetch::FetchError::PrefetchSkipped);
        assert_eq!(classify_vfs_error(&skipped), BridgeVfsErrorKind::Retryable);

        let budget = crate::VfsError::Fetch(crate::fetch::FetchError::TransitBudgetTooSmall {
            required_bytes: 8192,
            budget_bytes: 4096,
        });
        assert_eq!(
            classify_vfs_error(&budget),
            BridgeVfsErrorKind::InsufficientResources
        );

        let corrupt = crate::VfsError::Fetch(crate::fetch::FetchError::CorruptFragment {
            object_id: 42,
            reason: "bad layout".into(),
        });
        assert_eq!(
            classify_vfs_error(&corrupt),
            BridgeVfsErrorKind::DataCorruption
        );

        let decode =
            crate::VfsError::Fetch(crate::fetch::FetchError::Decode(ObjectError::InvalidMagic));
        assert_eq!(
            classify_vfs_error(&decode),
            BridgeVfsErrorKind::DataCorruption
        );

        let object = crate::VfsError::Object(ObjectError::InvalidMagic);
        assert_eq!(
            classify_vfs_error(&object),
            BridgeVfsErrorKind::DataCorruption
        );

        let missing_block = crate::VfsError::BlockNotFound(42, 3);
        assert_eq!(
            classify_vfs_error(&missing_block),
            BridgeVfsErrorKind::DataCorruption
        );
    }

    #[test]
    fn classify_vfs_error_maps_io_and_runtime_variants_to_bridge_categories() {
        let permission_denied =
            crate::VfsError::Io(std::io::Error::from(std::io::ErrorKind::PermissionDenied));
        assert_eq!(
            classify_vfs_error(&permission_denied),
            BridgeVfsErrorKind::PermissionDenied
        );

        let timed_out = crate::VfsError::Io(std::io::Error::from(std::io::ErrorKind::TimedOut));
        assert_eq!(classify_vfs_error(&timed_out), BridgeVfsErrorKind::TimedOut);

        let invalid = crate::VfsError::InvalidName("bad".into());
        assert_eq!(
            classify_vfs_error(&invalid),
            BridgeVfsErrorKind::InvalidInput
        );

        let io_unsupported = crate::VfsError::Io(std::io::Error::from(ErrorKind::Unsupported));
        assert_eq!(
            classify_vfs_error(&io_unsupported),
            BridgeVfsErrorKind::GenericFailure
        );
        assert_eq!(
            classify_vfs_error(&crate::VfsError::OperationNotSupported),
            BridgeVfsErrorKind::OperationNotSupported
        );

        let blocked = crate::VfsError::WouldBlock;
        assert_eq!(classify_vfs_error(&blocked), BridgeVfsErrorKind::Retryable);

        let remote_pending = crate::VfsError::RemoteContentPending;
        assert_eq!(
            classify_vfs_error(&remote_pending),
            BridgeVfsErrorKind::Retryable
        );

        let join_err = with_silenced_panic_hook(|| {
            tokio::runtime::Runtime::new()
                .expect("runtime")
                .block_on(async {
                    tokio::spawn(async move { panic!("boom") })
                        .await
                        .expect_err("task should panic")
                })
        });
        let join = crate::VfsError::Join(join_err);
        assert_eq!(
            classify_vfs_error(&join),
            BridgeVfsErrorKind::CriticalRuntimeFailure
        );

        let shutdown_join = crate::VfsError::ShutdownJoin("task cancelled".into());
        assert_ne!(join.to_string(), shutdown_join.to_string());
        assert_eq!(
            classify_vfs_error(&shutdown_join),
            BridgeVfsErrorKind::CriticalRuntimeFailure
        );

        let shutdown_metadata_timeout = crate::VfsError::ShutdownMetadataTimeout(1_000);
        assert_eq!(
            classify_vfs_error(&shutdown_metadata_timeout),
            BridgeVfsErrorKind::GenericFailure
        );

        let local_permission_denied = crate::VfsError::LocalPayload(LocalPayloadBackendError::Io(
            std::io::Error::from(ErrorKind::PermissionDenied),
        ));
        assert_eq!(
            classify_vfs_error(&local_permission_denied),
            BridgeVfsErrorKind::PermissionDenied
        );

        let local_capacity =
            crate::VfsError::LocalPayload(LocalPayloadBackendError::CapacityExhausted {
                needed: 4,
                free: 0,
            });
        assert_eq!(
            classify_vfs_error(&local_capacity),
            BridgeVfsErrorKind::StorageFull
        );

        let stage_timeout = crate::VfsError::UploadStage(UploadStageStoreError::Io(
            std::io::Error::from(ErrorKind::TimedOut),
        ));
        assert_eq!(
            classify_vfs_error(&stage_timeout),
            BridgeVfsErrorKind::TimedOut
        );
    }

    #[test]
    fn classify_vfs_error_preserves_repair_category() {
        let error = crate::VfsError::Meta(MetaError::RepairRequired("redb repair".into()));

        assert_eq!(
            classify_vfs_error(&error),
            BridgeVfsErrorKind::RepairRequired
        );
    }

    #[test]
    fn classify_vfs_error_preserves_typed_redb_repair_category() {
        let error = crate::VfsError::Meta(MetaError::RedbRepairRequired);

        assert_eq!(
            classify_vfs_error(&error),
            BridgeVfsErrorKind::RepairRequired
        );
    }

    #[test]
    fn classify_vfs_error_maps_fatal_metadata_lifecycle_to_repair_category() {
        let error = crate::VfsError::Meta(MetaError::LifecycleFatal);

        assert_eq!(
            classify_vfs_error(&error),
            BridgeVfsErrorKind::RepairRequired
        );
    }

    #[test]
    fn classify_vfs_error_preserves_remote_unavailable_category() {
        let error =
            crate::VfsError::Meta(MetaError::RemoteUnavailable("connection refused".into()));

        assert_eq!(
            classify_vfs_error(&error),
            BridgeVfsErrorKind::RemoteUnavailable
        );
    }

    #[test]
    fn classify_vfs_error_preserves_timeout_category() {
        let error = crate::VfsError::Meta(MetaError::Timeout("metadata command".into()));

        assert_eq!(classify_vfs_error(&error), BridgeVfsErrorKind::TimedOut);
    }

    #[test]
    fn classify_vfs_error_preserves_catch_up_deadline_category() {
        let error = crate::VfsError::Meta(MetaError::CatchUpDeadlineExceeded);

        assert_eq!(classify_vfs_error(&error), BridgeVfsErrorKind::TimedOut);
    }

    #[test]
    fn classify_vfs_error_preserves_catch_up_cancellation_as_retryable() {
        let error = crate::VfsError::Meta(MetaError::CatchUpCancelled);

        assert_eq!(classify_vfs_error(&error), BridgeVfsErrorKind::Retryable);
    }

    #[test]
    fn normalize_attr_times_clamps_negative_timestamps() {
        let mut attr = InodeAttr::new_file(11, 1, 1000, 1000, 0o644);
        attr.atime = -10;
        attr.mtime = -20;
        attr.ctime = -30;
        attr.crtime = -40;

        assert_eq!(
            normalize_attr_times(&attr),
            BridgeAttrTimes {
                atime_unix_nanos: 0,
                mtime_unix_nanos: 0,
                ctime_unix_nanos: 0,
                creation_time_unix_nanos: 0,
            }
        );
    }

    #[test]
    fn classify_vfs_error_preserves_cross_device_category() {
        assert_eq!(
            classify_vfs_error(&crate::VfsError::CrossDevice),
            BridgeVfsErrorKind::CrossDevice
        );
    }

    #[test]
    fn normalize_attr_times_uses_effective_creation_time() {
        let mut attr = InodeAttr::new_file(12, 1, 1000, 1000, 0o644);
        attr.atime = 10;
        attr.mtime = 20;
        attr.ctime = 30;
        attr.crtime = 0;

        assert_eq!(
            normalize_attr_times(&attr),
            BridgeAttrTimes {
                atime_unix_nanos: 10,
                mtime_unix_nanos: 20,
                ctime_unix_nanos: 30,
                creation_time_unix_nanos: 30,
            }
        );
    }
}
