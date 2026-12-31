//! Active local payload backend contract used by the current local-cache data path.
//!
//! The goal is to keep VFS/data-path code independent of backend internals
//! while still exposing the payload lifecycle states required for upload replay
//! and transition handling.

use bytes::Bytes;
use std::any::Any;
use uuid::Uuid;

/// Lifecycle state of a single locally persisted payload object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalPayloadLifecycleState {
    /// Payload object is not present in local storage.
    Missing,
    /// Payload object is present and dirty (needs upload).
    Dirty,
    /// Payload object is present and currently in-flight for upload.
    Uploading,
    /// Payload object is present and uploaded (not dirty/uploading).
    ///
    /// Note: this does not imply the payload object is evictable in every backend.
    /// Backend-specific constraints (for example pinning) may still prevent
    /// eviction.
    Uploaded,
}

/// Where a persisted local payload originated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalPayloadOrigin {
    /// Materialized locally by the write path and may need upload/publish work.
    Local,
    /// Downloaded from the published remote view for read-cache reuse.
    Downloaded,
    /// Durable local-only scratch payload.
    Scratch,
}

/// Upload state tracked per persisted local payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalPayloadUploadState {
    /// No upload work is pending for this payload object.
    None,
    /// The payload object is durably accepted locally and queued for background upload.
    Pending,
    /// The payload object is currently being uploaded by the background pipeline.
    Uploading,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
/// Aggregate storage usage counters for a local payload backend.
pub struct LocalPayloadStorageStats {
    /// Total bytes currently stored by the backend.
    pub current_bytes: u64,
    /// Total bytes considered dirty (pending upload).
    pub dirty_bytes: u64,
    /// Total bytes that are eligible for eviction (subject to backend constraints).
    pub evictable_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Per-object statistics returned by [`LocalPayloadBackend::object_stats`].
pub struct LocalPayloadObjectStats {
    /// Payload length in bytes.
    pub payload_len: u64,
    /// Current lifecycle state.
    pub lifecycle: LocalPayloadLifecycleState,
    /// Where the payload originated.
    pub origin: LocalPayloadOrigin,
    /// Upload state associated with this payload.
    pub upload_state: LocalPayloadUploadState,
    /// Last-access timestamp in Unix milliseconds.
    pub last_access_unix_millis: u64,
    /// Whether the backend currently considers this payload evictable.
    pub evictable: bool,
}

/// Index metadata captured before the scrub reads the payload file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObservedPayload {
    /// Object associated with the observation.
    pub object_id: u64,
    /// Recorded XXH64 of the payload, when available.
    pub xxh64: Option<u64>,
    /// Recorded file length in bytes.
    pub payload_len: u64,
    /// Lifecycle at the time of observation.
    pub lifecycle: LocalPayloadLifecycleState,
    /// Index sequence replaced by every rewrite. Access touches can also advance it.
    pub access_order: u64,
}

/// Result of revalidating a scrub observation for eviction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CorruptEvictionOutcome {
    /// Corruption was confirmed and the cache entry was removed.
    Evicted,
    /// Current state protects the payload or no verified checksum is available.
    NotEligible,
    /// The observed entry changed or disappeared.
    Changed,
    /// The file still matches the verified length and checksum.
    NotCorrupt,
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// Owned put request used by batch APIs.
pub struct LocalPayloadPut {
    /// Backend object id.
    pub object_id: u64,
    /// Payload bytes to persist.
    pub data: Bytes,
    /// Whether the backend may evict this payload under pressure.
    pub evictable: bool,
}

/// Backend-agnostic error surface for local payload operations.
#[derive(Debug, thiserror::Error)]
pub enum LocalPayloadBackendError {
    /// An underlying OS I/O operation failed.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// The backend cannot accept the write because it would exceed local capacity.
    #[error("local backend full: need {needed} bytes, free {free} bytes")]
    CapacityExhausted {
        /// How many bytes would be needed to perform the operation.
        needed: u64,
        /// How many bytes are currently free in the backend.
        free: u64,
    },
    /// A backend-specific error not otherwise classified by this contract.
    #[error("local backend operation failed: {0}")]
    Other(#[source] Box<dyn std::error::Error + Send + Sync>),
}

/// Which owners have already released an object selected for cleanup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PayloadCleanup {
    /// Only ordinary, clean cache entries may be evicted.
    Evict,
    /// The writer or namespace has relinquished this object.
    Discard,
}

/// Minimal local payload API required by read/write/upload paths.
pub trait LocalPayloadBackend: Send + Sync {
    /// Checks the cached physical-space reserve at scratch write admission.
    fn admit_scratch_write(&self) -> Result<(), LocalPayloadBackendError> {
        Err(std::io::Error::from(std::io::ErrorKind::Unsupported).into())
    }

    /// Persists admitted local-only objects before committing scratch metadata.
    fn put_scratch_batch(
        &self,
        _entries: &[LocalPayloadPut],
    ) -> Result<(), LocalPayloadBackendError> {
        Err(std::io::Error::from(std::io::ErrorKind::Unsupported).into())
    }

    /// Returns `self` as `dyn Any` for downcasting to a concrete backend type.
    fn as_any(&self) -> &dyn Any;

    /// Recheck a failed retained read under the mutation lock. Only a clean
    /// download still shorter than the requested range may be discarded.
    fn evict_truncated_download(
        &self,
        _object_id: u64,
        _required_len: u64,
    ) -> Result<CorruptEvictionOutcome, LocalPayloadBackendError> {
        Ok(CorruptEvictionOutcome::NotEligible)
    }

    /// Evicts an unchanged, eligible entry if a fresh read confirms corruption.
    /// Backends without scrub support leave the entry in place.
    fn evict_corrupt(
        &self,
        _object_id: u64,
        _observed: &ObservedPayload,
    ) -> Result<CorruptEvictionOutcome, LocalPayloadBackendError> {
        Ok(CorruptEvictionOutcome::NotEligible)
    }

    /// Returns the full payload bytes for `object_id`, if present.
    fn get(&self, object_id: u64) -> Option<Bytes>;

    /// Reads a byte range from the payload into `out`.
    ///
    /// Returns the number of bytes written on success, or `None` if the payload
    /// is not present.
    fn read_into(&self, object_id: u64, data_offset: usize, out: &mut [u8]) -> Option<usize>;

    /// Returns bytes suitable for upload for `object_id`, if present.
    fn get_for_upload(&self, object_id: u64) -> Option<Bytes>;

    /// Returns `true` if `object_id` exists in the backend storage.
    fn contains(&self, object_id: u64) -> bool;

    /// Provides a read-ahead hint to the backend that `object_id` will be used soon.
    fn advise_will_need(&self, object_id: u64);

    /// Persists payload data for `object_id`.
    ///
    /// An object ID names immutable content: repeated puts must use the same
    /// bytes, and changed content requires a fresh ID.
    ///
    /// `evictable` expresses whether the backend may evict the payload under
    /// storage pressure (subject to backend-specific constraints).
    fn put(
        &self,
        object_id: u64,
        data: &[u8],
        evictable: bool,
    ) -> Result<(), LocalPayloadBackendError>;

    /// Persists a payload and, for clean entries, its verified XXH64.
    /// The default implementation records no checksum.
    fn put_with_checksum(
        &self,
        object_id: u64,
        data: &[u8],
        evictable: bool,
        _xxh64: Option<u64>,
    ) -> Result<(), LocalPayloadBackendError> {
        self.put(object_id, data, evictable)
    }

    /// Convenience wrapper around [`Self::put`] taking an owned entry.
    fn put_owned(&self, put: LocalPayloadPut) -> Result<(), LocalPayloadBackendError> {
        self.put(put.object_id, put.data.as_ref(), put.evictable)
    }

    /// Persists multiple payload entries as a best-effort batch operation.
    fn put_batch(&self, entries: &[LocalPayloadPut]) -> Result<(), LocalPayloadBackendError> {
        for entry in entries {
            self.put_owned(entry.clone())?;
        }
        Ok(())
    }

    /// Persist immutable writer objects, returning only newly created IDs.
    /// Concurrent backends must identify previous owners under their mutation gates.
    fn put_writer_batch(
        &self,
        entries: &[LocalPayloadPut],
    ) -> Result<Vec<u64>, LocalPayloadBackendError> {
        let new: Vec<_> = entries
            .iter()
            .filter(|entry| !self.contains(entry.object_id))
            .cloned()
            .collect();
        self.put_batch(&new)?;
        Ok(new.iter().map(|entry| entry.object_id).collect())
    }

    /// Flushes any buffered payload data and makes it durable.
    fn sync_data(&self) -> Result<(), LocalPayloadBackendError>;

    /// Runs backend-specific maintenance to relieve local storage pressure.
    fn run_pressure_maintenance(&self) -> Result<(), LocalPayloadBackendError>;

    /// Marks `object_id` as currently being uploaded.
    ///
    /// Returns an error if the durable lifecycle transition cannot be committed.
    fn mark_uploading(&self, object_id: u64) -> Result<(), LocalPayloadBackendError>;
    /// Marks the entry as uploading and returns its dirty-order identity, when tracked.
    fn mark_uploading_with_order(
        &self,
        object_id: u64,
    ) -> Result<Option<u64>, LocalPayloadBackendError> {
        self.mark_uploading(object_id)?;
        Ok(None)
    }
    /// Marks the upload attempt for `object_id` as failed (payload remains dirty).
    ///
    /// Returns an error if the durable lifecycle transition cannot be committed.
    fn mark_upload_failed(&self, object_id: u64) -> Result<(), LocalPayloadBackendError>;
    /// Marks `object_id` as uploaded (no longer dirty).
    ///
    /// Returns an error if the durable lifecycle transition cannot be committed.
    fn mark_uploaded(&self, object_id: u64) -> Result<(), LocalPayloadBackendError>;

    /// Marks an upload complete, recording a verified checksum if the entry identity and length match.
    /// The default implementation records no checksum.
    fn mark_uploaded_with_checksum(
        &self,
        object_id: u64,
        _dirty_order: u64,
        _payload_len: u64,
        _xxh64: u64,
    ) -> Result<(), LocalPayloadBackendError> {
        self.mark_uploaded(object_id)
    }

    /// Pins `object_id` to prevent eviction.
    fn pin(&self, object_id: u64);
    /// Unpins `object_id`, allowing eviction if otherwise eligible.
    fn unpin(&self, object_id: u64);

    /// Pins all payload objects listed in `object_ids`.
    fn pin_batch(&self, object_ids: &[u64]) {
        for &object_id in object_ids {
            self.pin(object_id);
        }
    }

    /// Unpins all payload objects listed in `object_ids`.
    fn unpin_batch(&self, object_ids: &[u64]) {
        for &object_id in object_ids {
            self.unpin(object_id);
        }
    }

    /// Removes `object_id` from the backend.
    ///
    /// Returns an error if the durable lifecycle removal cannot be committed.
    fn remove(&self, object_id: u64) -> Result<(), LocalPayloadBackendError>;
    /// Removes all payload objects listed in `object_ids` from the backend.
    ///
    /// Returns an error if the durable lifecycle removal cannot be committed.
    fn remove_batch(&self, object_ids: &[u64]) -> Result<(), LocalPayloadBackendError>;

    /// Run companion cleanup for eligible objects under the same mutation
    /// gates as pinning and removal. The callback must not reenter the backend.
    /// Return true from the callback to also remove the primary payload.
    fn cleanup_unpinned(
        &self,
        _object_ids: &[u64],
        _mode: PayloadCleanup,
        _cleanup: &mut dyn FnMut(u64) -> std::io::Result<bool>,
    ) -> Result<Vec<u64>, LocalPayloadBackendError> {
        Err(std::io::Error::from(std::io::ErrorKind::Unsupported).into())
    }

    /// Returns the ordered snapshot of dirty payload object ids.
    fn dirty_object_ids(&self) -> Vec<u64>;

    /// Returns the number of dirty payload objects in the current snapshot.
    fn dirty_object_count(&self) -> usize {
        self.dirty_object_ids().len()
    }

    /// Returns the dirty payload object count, or `None` when it cannot be read.
    fn try_dirty_object_count(&self) -> Option<usize> {
        Some(self.dirty_object_count())
    }

    /// Returns the lifecycle state for `object_id`.
    fn lifecycle_state(&self, object_id: u64) -> LocalPayloadLifecycleState;

    /// Returns `true` if `object_id` is currently considered evictable.
    fn is_evictable(&self, object_id: u64) -> bool;

    /// Returns aggregate storage statistics, or zeros when they are unavailable.
    fn storage_stats(&self) -> LocalPayloadStorageStats {
        self.try_storage_stats().unwrap_or_default()
    }

    /// Returns aggregate storage statistics, or `None` when the backend does
    /// not keep them or cannot read them.
    fn try_storage_stats(&self) -> Option<LocalPayloadStorageStats> {
        None
    }

    /// Returns per-object statistics for `object_id`, if available.
    fn object_stats(&self, object_id: u64) -> Option<LocalPayloadObjectStats> {
        let _ = object_id;
        None
    }

    /// Distinguish a confirmed index miss from an unsupported or unreadable index.
    fn try_object_stats(
        &self,
        object_id: u64,
    ) -> Result<Option<LocalPayloadObjectStats>, LocalPayloadBackendError> {
        self.object_stats(object_id)
            .map(Some)
            .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::Unsupported).into())
    }

    /// Read a diagnostic batch in input order, retaining misses and duplicate ids.
    fn object_stats_batch(&self, ids: &[u64]) -> Vec<Option<LocalPayloadObjectStats>> {
        ids.iter().map(|&id| self.object_stats(id)).collect()
    }

    /// Visit indexed payloads without updating access order. Discard partial
    /// aggregates if enumeration fails.
    fn visit_object_stats(
        &self,
        visit: &mut dyn FnMut(u64, LocalPayloadObjectStats),
    ) -> Result<(), LocalPayloadBackendError> {
        for id in self.object_ids() {
            if let Some(stats) = self.object_stats(id) {
                visit(id, stats);
            }
        }
        Ok(())
    }

    /// Returns all payload object ids known to the backend.
    fn object_ids(&self) -> Vec<u64> {
        Vec::new()
    }
}

/// Derive a stable 16-byte local backend volume UUID from a format UUID string.
///
/// Accepts plain UUID strings and falls back to deterministic UUIDv5 over the
/// provided bytes so legacy/non-UUID values still map consistently.
pub fn derive_backend_volume_uuid(volume_uuid: &str) -> [u8; 16] {
    Uuid::parse_str(volume_uuid)
        .unwrap_or_else(|_| Uuid::new_v5(&Uuid::NAMESPACE_URL, volume_uuid.as_bytes()))
        .into_bytes()
}

#[cfg(test)]
pub(crate) mod contract_tests {
    use super::{LocalPayloadBackend, LocalPayloadLifecycleState};

    pub(crate) fn assert_local_payload_backend_contract<B, G, F>(factory: F)
    where
        B: LocalPayloadBackend,
        F: Fn() -> (B, G),
    {
        dirty_upload_lifecycle_roundtrip(&factory);
        dirty_snapshot_ordering(&factory);
        remove_operations_clear_visibility(&factory);
    }

    fn dirty_upload_lifecycle_roundtrip<B, G, F>(factory: &F)
    where
        B: LocalPayloadBackend,
        F: Fn() -> (B, G),
    {
        let (backend, _guard) = factory();
        let object_id = 101;

        assert_eq!(
            backend.lifecycle_state(object_id),
            LocalPayloadLifecycleState::Missing
        );

        backend.put(object_id, b"dirty-payload", false).unwrap();
        backend.sync_data().unwrap();
        assert!(backend.contains(object_id));
        assert_eq!(
            backend.get(object_id).unwrap().as_ref(),
            b"dirty-payload",
            "read path must return persisted bytes"
        );
        assert_eq!(
            backend.lifecycle_state(object_id),
            LocalPayloadLifecycleState::Dirty
        );
        assert_eq!(backend.dirty_object_ids(), vec![object_id]);

        backend.mark_uploading(object_id).unwrap();
        assert_eq!(
            backend.lifecycle_state(object_id),
            LocalPayloadLifecycleState::Uploading
        );
        assert_eq!(backend.dirty_object_ids(), vec![object_id]);
        assert_eq!(
            backend.get_for_upload(object_id).unwrap().as_ref(),
            b"dirty-payload",
            "upload reread must return persisted bytes"
        );

        backend.mark_upload_failed(object_id).unwrap();
        assert_eq!(
            backend.lifecycle_state(object_id),
            LocalPayloadLifecycleState::Dirty
        );
        assert_eq!(backend.dirty_object_ids(), vec![object_id]);

        backend.mark_uploading(object_id).unwrap();
        backend.mark_uploaded(object_id).unwrap();
        assert_eq!(
            backend.lifecycle_state(object_id),
            LocalPayloadLifecycleState::Uploaded
        );
        assert!(
            backend.dirty_object_ids().is_empty(),
            "uploaded payload object must no longer be dirty"
        );
    }

    fn dirty_snapshot_ordering<B, G, F>(factory: &F)
    where
        B: LocalPayloadBackend,
        F: Fn() -> (B, G),
    {
        let (backend, _guard) = factory();

        backend.put(1, b"a", false).unwrap();
        backend.put(2, b"b", true).unwrap();
        backend.put(3, b"c", false).unwrap();
        backend.sync_data().unwrap();

        assert_eq!(
            backend.dirty_object_ids(),
            vec![1, 3],
            "dirty snapshot must remain deterministic oldest-first"
        );
        assert_eq!(
            backend.lifecycle_state(2),
            LocalPayloadLifecycleState::Uploaded
        );
    }

    fn remove_operations_clear_visibility<B, G, F>(factory: &F)
    where
        B: LocalPayloadBackend,
        F: Fn() -> (B, G),
    {
        let (backend, _guard) = factory();

        backend.put(10, b"x", false).unwrap();
        backend.put(11, b"y", false).unwrap();
        backend.sync_data().unwrap();

        backend.remove(10).unwrap();
        assert_eq!(
            backend.lifecycle_state(10),
            LocalPayloadLifecycleState::Missing
        );
        assert!(!backend.contains(10));

        backend.remove_batch(&[11, 12]).unwrap();
        assert_eq!(
            backend.lifecycle_state(11),
            LocalPayloadLifecycleState::Missing
        );
        assert!(
            backend.dirty_object_ids().is_empty(),
            "removed payload objects must no longer appear as dirty"
        );
    }
}
