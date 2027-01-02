use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use studiofs_meta::engine::{
    DeferredDeleteRecord, LocalOutboundAckSnapshot, LocalStorageCompactionResult,
    LocalStorageDiagnostics, MetadataAuthorityStatus, MetadataCheckpointFreshnessDiagnostics,
    MetadataCoherenceProgress, MetadataInvalidationDiagnostics, MetadataReplicationBacklog,
    MetadataWriteObservability, PendingCreateRecord, PgSyncDiagnostics, PgSyncStatus, UndoLogKind,
    UndoLogRecord,
};
use studiofs_meta::snapshot_ports::{
    SnapshotCleanupStore, SnapshotJobStore, SnapshotPolicyStore, SnapshotSourceReader,
    UploadedFragmentLedger,
};
use studiofs_meta::{
    AccessLevel, ChunkId, DirEntry, DirEntryValue, FormatInfo, Ino, InodeAttr,
    InodeLifecycleRecord, MetaAcl, MetaEngine, MetaEngineCore, MetaFormat, MetaFsOps, MetaGc,
    MetaInodes, MetaNamespace, MetaPayloadObjects, MetaRecovery, MetaReplication, MetaResult,
    MetaSymlink, MetaXattr, NamespaceMutation, RenameAtomicResult, ResolvedSliceSpan, SliceRange,
    SliceRecord, SyncMetaEngineAdapter, execute_sync_meta, trash::MetaRetainedStore,
};
use tokio::task;
use tokio_util::sync::CancellationToken;

use super::{VfsError, VfsResult};

/// Runtime-facing wrapper over metadata engine methods used when committing file
/// graph updates and optional attribute changes.
pub trait VfsCommitMeta: Send + Sync {
    /// Flush overlay slice data for regular files and optionally update the inode
    /// attributes in one metadata operation.
    fn flush_regular_file_overlay_slices_with_attr(
        &self,
        ino: Ino,
        chunk_slices: &[(ChunkId, Vec<SliceRecord>)],
        attr: Option<&InodeAttr>,
    ) -> MetaResult<Option<InodeAttr>>;

    /// Apply ordered regular-file overlay updates in one metadata transaction.
    fn apply_regular_file_overlay_batch(
        &self,
        mutations: &[studiofs_meta::RegularFileOverlayMutation],
    ) -> MetaResult<Vec<Option<InodeAttr>>>;
}

/// Optional retained-trash capability exposed through the runtime facade.
pub trait VfsRetainedStoreProvider: Send + Sync {
    /// Local retained-store capability, absent for engines without it.
    fn retained_store(&self) -> Option<&dyn MetaRetainedStore>;
}

impl<T> VfsRetainedStoreProvider for T
where
    T: ?Sized + MetaEngine,
{
    fn retained_store(&self) -> Option<&dyn MetaRetainedStore> {
        MetaEngine::retained_store(self)
    }
}

/// Optional Snapshot v2 ports exposed through the runtime metadata facade.
pub trait VfsSnapshotProvider: Send + Sync {
    /// Returns the durable snapshot job store, when the backend supports it.
    fn snapshot_job_store(&self) -> Option<Arc<dyn SnapshotJobStore>>;

    /// Returns the immutable snapshot source reader, when the backend supports it.
    fn snapshot_source_reader(&self) -> Option<Arc<dyn SnapshotSourceReader>>;

    /// Returns the durable Snapshot v2 cleanup store, when supported.
    fn snapshot_cleanup_store(&self) -> Option<Arc<dyn SnapshotCleanupStore>>;

    /// Returns the durable Snapshot v2 daily-policy store, when supported.
    fn snapshot_policy_store(&self) -> Option<Arc<dyn SnapshotPolicyStore>>;
}

impl<T> VfsSnapshotProvider for T
where
    T: ?Sized + MetaEngine,
{
    fn snapshot_job_store(&self) -> Option<Arc<dyn SnapshotJobStore>> {
        MetaEngine::snapshot_job_store(self)
    }

    fn snapshot_source_reader(&self) -> Option<Arc<dyn SnapshotSourceReader>> {
        MetaEngine::snapshot_source_reader(self)
    }

    fn snapshot_cleanup_store(&self) -> Option<Arc<dyn SnapshotCleanupStore>> {
        MetaEngine::snapshot_cleanup_store(self)
    }

    fn snapshot_policy_store(&self) -> Option<Arc<dyn SnapshotPolicyStore>> {
        MetaEngine::snapshot_policy_store(self)
    }
}

impl<T> VfsCommitMeta for T
where
    T: ?Sized + MetaEngine,
{
    fn flush_regular_file_overlay_slices_with_attr(
        &self,
        ino: Ino,
        chunk_slices: &[(ChunkId, Vec<SliceRecord>)],
        attr: Option<&InodeAttr>,
    ) -> MetaResult<Option<InodeAttr>> {
        <T as MetaEngine>::flush_regular_file_overlay_slices_with_attr(
            self,
            ino,
            chunk_slices,
            attr,
        )
    }

    fn apply_regular_file_overlay_batch(
        &self,
        mutations: &[studiofs_meta::RegularFileOverlayMutation],
    ) -> MetaResult<Vec<Option<InodeAttr>>> {
        <T as MetaEngine>::apply_regular_file_overlay_batch(self, mutations)
    }
}

/// Combined metadata surface required by the VFS runtime.
pub trait VfsMeta:
    Send
    + Sync
    + VfsCommitMeta
    + VfsSnapshotProvider
    + VfsRetainedStoreProvider
    + MetaEngineCore
    + MetaFormat
    + MetaInodes
    + MetaNamespace
    + MetaFsOps
    + MetaPayloadObjects
    + MetaGc
    + MetaRecovery
    + MetaSymlink
    + MetaXattr
    + MetaAcl
    + MetaReplication
    + UploadedFragmentLedger
{
    /// Return local metadata write timing through the runtime metadata facade.
    ///
    /// This explicit forwarding method preserves the concrete backend override
    /// when the VFS stores metadata as `dyn VfsMeta`.
    fn vfs_metadata_write_observability(&self) -> MetadataWriteObservability;
}

impl<T> VfsMeta for T
where
    T: ?Sized
        + Send
        + Sync
        + VfsCommitMeta
        + VfsSnapshotProvider
        + VfsRetainedStoreProvider
        + MetaEngineCore
        + MetaFormat
        + MetaInodes
        + MetaNamespace
        + MetaFsOps
        + MetaPayloadObjects
        + MetaGc
        + MetaRecovery
        + MetaSymlink
        + MetaXattr
        + MetaAcl
        + MetaReplication
        + UploadedFragmentLedger,
{
    fn vfs_metadata_write_observability(&self) -> MetadataWriteObservability {
        MetaEngineCore::metadata_write_observability(self)
    }
}

/// Read path runtime metadata facade used by VFS read-path operations.
pub trait ReadPathMeta: Send + Sync + MetaInodes + MetaPayloadObjects {}
impl<T> ReadPathMeta for T where T: ?Sized + Send + Sync + MetaInodes + MetaPayloadObjects {}

/// ACL-specific metadata facade for VFS callers.
pub trait AclMeta: Send + Sync + MetaInodes + MetaAcl {}
impl<T> AclMeta for T where T: ?Sized + Send + Sync + MetaInodes + MetaAcl {}

/// Upload path metadata facade used while staging and publishing file payloads.
pub trait UploadMeta: Send + Sync + MetaInodes + MetaPayloadObjects + MetaGc {}
impl<T> UploadMeta for T where T: ?Sized + Send + Sync + MetaInodes + MetaPayloadObjects + MetaGc {}

/// Metadata facade required by janitor maintenance tasks.
pub trait JanitorMeta:
    Send
    + Sync
    + MetaEngineCore
    + MetaInodes
    + MetaNamespace
    + MetaPayloadObjects
    + MetaGc
    + MetaRecovery
    + MetaReplication
{
}
impl<T> JanitorMeta for T where
    T: ?Sized
        + Send
        + Sync
        + MetaEngineCore
        + MetaInodes
        + MetaNamespace
        + MetaPayloadObjects
        + MetaGc
        + MetaRecovery
        + MetaReplication
{
}

macro_rules! forward_method {
    (fn $name:ident(&self $(, $arg:ident : $argty:ty)* $(,)?) -> $ret:ty) => {
        fn $name(&self $(, $arg: $argty)*) -> $ret {
            self.inner.$name($($arg),*)
        }
    };
    (fn $name:ident(&self $(, $arg:ident : $argty:ty)* $(,)?)) => {
        fn $name(&self $(, $arg: $argty)*) {
            self.inner.$name($($arg),*)
        }
    };
}

struct RuntimeMetaHandle<M: ?Sized> {
    inner: Arc<M>,
}

impl<M: ?Sized> RuntimeMetaHandle<M> {
    fn new(inner: Arc<M>) -> Self {
        Self { inner }
    }
}

impl<M: ?Sized + VfsCommitMeta> VfsCommitMeta for RuntimeMetaHandle<M> {
    forward_method!(
        fn apply_regular_file_overlay_batch(
            &self,
            mutations: &[studiofs_meta::RegularFileOverlayMutation],
        ) -> MetaResult<Vec<Option<InodeAttr>>>
    );
    forward_method!(
        fn flush_regular_file_overlay_slices_with_attr(
            &self,
            ino: Ino,
            chunk_slices: &[(ChunkId, Vec<SliceRecord>)],
            attr: Option<&InodeAttr>,
        ) -> MetaResult<Option<InodeAttr>>
    );
}

impl<M: ?Sized + VfsRetainedStoreProvider> VfsRetainedStoreProvider for RuntimeMetaHandle<M> {
    forward_method!(fn retained_store(&self) -> Option<&dyn MetaRetainedStore>);
}

impl<M: ?Sized + VfsSnapshotProvider> VfsSnapshotProvider for RuntimeMetaHandle<M> {
    forward_method!(fn snapshot_job_store(&self) -> Option<Arc<dyn SnapshotJobStore>>);
    forward_method!(fn snapshot_source_reader(&self) -> Option<Arc<dyn SnapshotSourceReader>>);
    forward_method!(fn snapshot_cleanup_store(&self) -> Option<Arc<dyn SnapshotCleanupStore>>);
    forward_method!(fn snapshot_policy_store(&self) -> Option<Arc<dyn SnapshotPolicyStore>>);
}

impl<M: ?Sized + UploadedFragmentLedger> UploadedFragmentLedger for RuntimeMetaHandle<M> {
    forward_method!(fn fragment_ledger_volume_id(
        &self,
    ) -> MetaResult<studiofs_meta::snapshot::VolumeId>);
    forward_method!(fn claim_uploaded_fragment_reconciliation(
        &self,
        owner: &str,
    ) -> MetaResult<Vec<studiofs_meta::snapshot_ports::UploadedFragmentReconciliationClaim>>);
    forward_method!(fn finish_uploaded_fragment_reconciliation(
        &self,
        owner: &str,
        claim: &studiofs_meta::snapshot_ports::UploadedFragmentReconciliationClaim,
        outcome: studiofs_meta::snapshot_ports::UploadedFragmentReconciliationOutcome,
    ) -> MetaResult<()>);
    forward_method!(fn claim_uploaded_object_deletion(
        &self,
        object_id: u64,
        owner: &str,
    ) -> MetaResult<studiofs_meta::snapshot_ports::UploadedObjectDeletionClaim>);
    forward_method!(fn finish_uploaded_object_deletion(
        &self,
        object_id: u64,
        owner: &str,
        fencing_token: i64,
        outcome: studiofs_meta::snapshot_ports::UploadedObjectDeletionOutcome,
    ) -> MetaResult<()>);
    forward_method!(fn begin_fragment_upload(
        &self,
        entry: &studiofs_meta::snapshot_ports::UploadedFragmentLedgerEntry,
    ) -> MetaResult<()>);
    forward_method!(fn begin_fragment_uploads(
        &self,
        entries: &[studiofs_meta::snapshot_ports::UploadedFragmentLedgerEntry],
    ) -> MetaResult<()>);
    forward_method!(fn confirm_fragment_uploaded(
        &self,
        entry: &studiofs_meta::snapshot_ports::UploadedFragmentLedgerEntry,
    ) -> MetaResult<()>);
    forward_method!(fn confirm_fragment_uploads(
        &self,
        entries: &[studiofs_meta::snapshot_ports::UploadedFragmentLedgerEntry],
    ) -> MetaResult<()>);
    forward_method!(fn report_quiescent_payload_upload_watermark(&self) -> MetaResult<Option<u64>>);
}

impl<M: ?Sized + MetaEngineCore> MetaEngineCore for RuntimeMetaHandle<M> {
    forward_method!(fn tier_policy_store(&self) -> Option<&dyn studiofs_meta::tier::TierPolicyStore>);
    forward_method!(fn attachment_store(&self) -> Option<&dyn studiofs_meta::attachments::AttachmentStore>);
    forward_method!(fn create_scratch_entry(&self, parent: Ino, name: &[u8], attr: &InodeAttr) -> MetaResult<()>);
    forward_method!(fn create_scratch_symlink(&self, parent: Ino, name: &[u8], target: &[u8], attr: &InodeAttr) -> MetaResult<()>);
    forward_method!(fn lookup_scratch_entry(&self, parent: Ino, name: &[u8]) -> MetaResult<Option<Ino>>);
    forward_method!(fn readdir_scratch(&self, parent: Ino) -> MetaResult<Vec<(Vec<u8>, InodeAttr)>>);
    forward_method!(fn has_scratch_children(&self, parent: Ino) -> MetaResult<bool>);
    forward_method!(fn get_scratch_attr(&self, ino: Ino) -> MetaResult<InodeAttr>);
    forward_method!(fn set_scratch_attr(&self, attr: &InodeAttr) -> MetaResult<()>);
    forward_method!(fn truncate_scratch(&self, ino: Ino, new_size: u64, attr: &InodeAttr) -> MetaResult<Vec<u64>>);
    forward_method!(fn commit_scratch_overlay(&self, ino: Ino, chunks: &[(studiofs_meta::schema::ChunkId, Vec<studiofs_meta::schema::SliceRecord>)]) -> MetaResult<Vec<u64>>);
    forward_method!(fn commit_scratch_overlay_with_times(&self, ino: Ino, chunks: &[(studiofs_meta::schema::ChunkId, Vec<studiofs_meta::schema::SliceRecord>)], times: Option<(i64, i64)>) -> MetaResult<Vec<u64>>);
    forward_method!(fn get_scratch_overlay(&self, ino: Ino, chunk: studiofs_meta::schema::ChunkId) -> MetaResult<Option<studiofs_meta::schema::RegularFileChunkState>>);
    forward_method!(fn lookup_scratch_slices(&self, ino: Ino, offset: u64, length: u64) -> MetaResult<Vec<studiofs_meta::ResolvedSliceSpan>>);
    forward_method!(fn get_scratch_symlink_target(&self, ino: Ino) -> MetaResult<Vec<u8>>);
    forward_method!(fn unlink_scratch_entry(&self, parent: Ino, name: &[u8], keep_open_inode: bool) -> MetaResult<(InodeAttr, Vec<u64>)>);
    forward_method!(fn clean_scratch_entry(&self, parent: Ino, name: &[u8], expected_ino: Ino, kind: studiofs_meta::FileType, mtime_cutoff: Option<i64>) -> MetaResult<(InodeAttr, Vec<u64>)>);
    forward_method!(fn finalize_orphan_scratch_inode(&self, ino: Ino) -> MetaResult<Vec<u64>>);
    forward_method!(fn rmdir_scratch_entry(&self, parent: Ino, name: &[u8]) -> MetaResult<InodeAttr>);
    forward_method!(fn rename_scratch_entry(&self, parent: Ino, name: &[u8], new_parent: Ino, new_name: &[u8], replace_if_exists: bool, keep_displaced_open: bool) -> MetaResult<studiofs_meta::ScratchRenameResult>);
    forward_method!(fn demote_scratch_entry(&self, source: (Ino, &[u8]), target: (Ino, &[u8]), plan: &studiofs_meta::engine::ScratchDemotion) -> MetaResult<studiofs_meta::ScratchRenameResult>);
    forward_method!(fn promote_scratch_entry(&self, source: (Ino, &[u8]), target: (Ino, &[u8]), ino: Ino, frozen: &std::collections::HashSet<Ino>, replace: bool) -> MetaResult<(studiofs_meta::RenameAtomicResult, Vec<InodeAttr>)>);
    forward_method!(fn list_tracked_parent_scratch_entries(&self) -> MetaResult<Vec<(Ino, Vec<u8>, InodeAttr)>>);
    forward_method!(fn scratch_replay_merge_generation(&self) -> u64);
    forward_method!(fn promote_scratch_in_place(&self, parent: Ino, name: &[u8], ino: Ino, frozen: &std::collections::HashSet<Ino>, kept_scratch: &std::collections::HashSet<Ino>, conflict_client: Option<&str>) -> MetaResult<studiofs_meta::ScratchAutoPromoteResult>);
    forward_method!(fn set_scratch_xattr(&self, ino: Ino, name: &[u8], value: &[u8]) -> MetaResult<()>);
    forward_method!(fn set_scratch_xattr_with_flags(&self, ino: Ino, name: &[u8], value: &[u8], flags: u32) -> MetaResult<()>);
    forward_method!(fn get_scratch_xattr(&self, ino: Ino, name: &[u8]) -> MetaResult<Option<Vec<u8>>>);
    forward_method!(fn remove_scratch_xattr(&self, ino: Ino, name: &[u8]) -> MetaResult<()>);
    forward_method!(fn list_scratch_xattrs(&self, ino: Ino) -> MetaResult<Vec<Vec<u8>>>);
    forward_method!(fn list_scratch_conflicts(&self) -> MetaResult<Vec<studiofs_meta::ScratchConflictRecord>>);
    forward_method!(fn clear_scratch_conflict(&self, ino: Ino) -> MetaResult<bool>);
    forward_method!(fn list_scratch_orphans(&self) -> MetaResult<Vec<studiofs_meta::ScratchOrphanRecord>>);
    forward_method!(fn restore_scratch_orphan(&self, timestamp_unix_ms: u64, root_old_path: &[u8], target_parent: Option<Ino>, target_name: Option<&[u8]>) -> MetaResult<InodeAttr>);
    forward_method!(fn inspect_scratch_consistency(&self) -> MetaResult<studiofs_meta::ScratchConsistencyReport>);
    forward_method!(fn repair_scratch_consistency(&self) -> MetaResult<studiofs_meta::ScratchConsistencyRepairSummary>);
    forward_method!(fn set_scratch_cache_dir(&self, cache_dir: std::path::PathBuf) -> MetaResult<()>);
    forward_method!(fn scratch_orphans_dir(&self) -> MetaResult<std::path::PathBuf>);
    forward_method!(fn load_ignore_rules_cache(&self) -> MetaResult<Option<Vec<u8>>>);
    forward_method!(fn store_ignore_rules_cache(&self, snapshot: &[u8]) -> MetaResult<()>);
    forward_method!(fn metadata_write_observability(&self) -> MetadataWriteObservability);
    forward_method!(fn try_acquire_global_janitor_lock(&self) -> MetaResult<bool>);
    forward_method!(fn release_global_janitor_lock(&self) -> MetaResult<()>);
    forward_method!(fn get_global_snapshot_pins(&self) -> MetaResult<HashSet<u64>>);
    forward_method!(
        fn acquire_file_lock_lease(
            &self,
            ino: Ino,
            kind: studiofs_meta::HardLockKind,
            lease_ttl: Duration,
        ) -> MetaResult<studiofs_meta::FileLockLeaseAcquireOutcome>
    );
    forward_method!(
        fn release_file_lock_lease(
            &self,
            ino: Ino,
        ) -> MetaResult<studiofs_meta::FileLockLeaseReleaseOutcome>
    );
    forward_method!(
        fn renew_file_lock_lease(
            &self,
            ino: Ino,
            lease_ttl: Duration,
        ) -> MetaResult<studiofs_meta::FileLockLeaseRenewOutcome>
    );
    forward_method!(
        fn current_file_lock_lease(
            &self,
            ino: Ino,
        ) -> MetaResult<Option<studiofs_meta::FileLockLease>>
    );
    forward_method!(fn ensure_known_file_lock_monitoring(&self) -> MetaResult<()>);
    forward_method!(fn known_file_lock_lease(&self, ino: Ino) -> Option<studiofs_meta::FileLockLease>);
}

impl<M: ?Sized + MetaFormat> MetaFormat for RuntimeMetaHandle<M> {
    forward_method!(fn set_format_info(&self, info: &FormatInfo) -> MetaResult<()>);
    forward_method!(fn get_format_info(&self) -> MetaResult<FormatInfo>);
}

impl<M: ?Sized + MetaInodes> MetaInodes for RuntimeMetaHandle<M> {
    forward_method!(fn logical_usage(&self, pending: &std::collections::HashMap<Ino, u64>) -> MetaResult<u128>);
    forward_method!(fn get_counter(&self, name: &str) -> MetaResult<u64>);
    forward_method!(fn incr_counter(&self, name: &str, delta: u64) -> MetaResult<u64>);
    forward_method!(fn decr_counter(&self, name: &str, delta: u64) -> MetaResult<u64>);
    forward_method!(fn set_counter(&self, name: &str, value: u64) -> MetaResult<()>);
    forward_method!(fn next_inode(&self) -> MetaResult<Ino>);
    forward_method!(fn next_inode_ids(&self, count: u32) -> MetaResult<Vec<Ino>>);
    forward_method!(fn get_attr(&self, ino: Ino) -> MetaResult<InodeAttr>);
    forward_method!(fn path_snapshot(&self) -> MetaResult<Box<dyn studiofs_meta::engine::PathReadSnapshot>>);
    forward_method!(fn inode_sync_evidence(&self, ino: Ino, include_objects: bool) -> MetaResult<studiofs_meta::engine::InodeSyncEvidence>);
    forward_method!(fn get_inode_lifecycle(&self, ino: Ino) -> MetaResult<Option<InodeLifecycleRecord>>);
    forward_method!(fn list_inode_lifecycles(&self) -> MetaResult<Vec<InodeLifecycleRecord>>);
    forward_method!(fn get_attrs_batch(&self, inos: &[Ino]) -> MetaResult<Vec<InodeAttr>>);
    forward_method!(fn set_attr(&self, attr: &InodeAttr) -> MetaResult<()>);
    forward_method!(fn remove_attr(&self, ino: Ino) -> MetaResult<()>);
    forward_method!(fn list_inode_attrs(&self) -> MetaResult<Vec<InodeAttr>>);
    forward_method!(fn list_inode_ids_after(&self, after: Option<Ino>, limit: usize) -> MetaResult<Vec<Ino>>);
}

impl<M: ?Sized + MetaNamespace> MetaNamespace for RuntimeMetaHandle<M> {
    forward_method!(fn lookup(&self, parent: Ino, name: &[u8]) -> MetaResult<DirEntryValue>);
    forward_method!(fn readdir(&self, parent: Ino) -> MetaResult<Vec<DirEntry>>);
    forward_method!(fn has_authoritative_binding(&self, ino: Ino) -> MetaResult<bool>);
    forward_method!(fn entry_bindings_for_inode(&self, ino: Ino) -> MetaResult<Vec<(Ino, Vec<u8>)>>);
    forward_method!(
        fn add_entry(
            &self,
            parent: Ino,
            name: &[u8],
            entry: &DirEntryValue,
        ) -> MetaResult<()>
    );
    forward_method!(fn remove_entry(&self, parent: Ino, name: &[u8]) -> MetaResult<DirEntryValue>);
    forward_method!(
        fn remove_entry_if_matches(
            &self,
            parent: Ino,
            name: &[u8],
            expected_ino: Ino,
        ) -> MetaResult<Option<DirEntryValue>>
    );

    forward_method!(
        fn remove_dangling_entry_if_matches(
            &self,
            parent: Ino,
            name: &[u8],
            expected_ino: Ino,
        ) -> MetaResult<Option<DirEntryValue>>
    );
}

impl<M: ?Sized + MetaFsOps> MetaFsOps for RuntimeMetaHandle<M> {
    forward_method!(
        fn apply_namespace_mutations(
            &self,
            mutations: &[NamespaceMutation],
        ) -> MetaResult<Vec<InodeAttr>>
    );
    forward_method!(
        fn create_file(
            &self,
            parent: Ino,
            name: &[u8],
            uid: u32,
            gid: u32,
            mode: u16,
        ) -> MetaResult<InodeAttr>
    );
    forward_method!(
        fn create_file_with_ino(
            &self,
            ino: Ino,
            parent: Ino,
            name: &[u8],
            uid: u32,
            gid: u32,
            mode: u16,
        ) -> MetaResult<InodeAttr>
    );
    forward_method!(
        fn create_dir(
            &self,
            parent: Ino,
            name: &[u8],
            uid: u32,
            gid: u32,
            mode: u16,
        ) -> MetaResult<InodeAttr>
    );
    forward_method!(
        fn create_dir_with_ino(
            &self,
            ino: Ino,
            parent: Ino,
            name: &[u8],
            uid: u32,
            gid: u32,
            mode: u16,
        ) -> MetaResult<InodeAttr>
    );
    forward_method!(fn unlink(&self, parent: Ino, name: &[u8]) -> MetaResult<InodeAttr>);
    forward_method!(
        fn unlink_open_handle(&self, parent: Ino, name: &[u8]) -> MetaResult<InodeAttr>
    );
    forward_method!(
        fn rmdir_returning_removed(&self, parent: Ino, name: &[u8], expected_ino: Option<Ino>) -> MetaResult<Option<(Ino, Option<InodeAttr>)>>
    );
    forward_method!(
        fn rename_atomic(
            &self,
            parent: Ino,
            name: &[u8],
            new_parent: Ino,
            new_name: &[u8],
            replace_if_exists: bool,
            retain_displaced_inode: bool,
        ) -> MetaResult<RenameAtomicResult>
    );
    forward_method!(
        fn create_symlink(
            &self,
            parent: Ino,
            name: &[u8],
            target: &[u8],
            uid: u32,
            gid: u32,
        ) -> MetaResult<InodeAttr>
    );
    forward_method!(
        fn link_atomic(
            &self,
            ino: Ino,
            new_parent: Ino,
            new_name: &[u8],
        ) -> MetaResult<InodeAttr>
    );
}

impl<M: ?Sized + MetaPayloadObjects> MetaPayloadObjects for RuntimeMetaHandle<M> {
    forward_method!(
        fn lookup_regular_file_chunk_slices(
            &self,
            ino: Ino,
            chunk_id: ChunkId,
            chunk_range: SliceRange,
        ) -> MetaResult<Vec<ResolvedSliceSpan>>
    );
    forward_method!(
        fn lookup_regular_file_slices(
            &self,
            ino: Ino,
            offset: u64,
            length: u64,
        ) -> MetaResult<Vec<ResolvedSliceSpan>>
    );
    forward_method!(
        fn lookup_regular_file_stored_slices(
            &self,
            ino: Ino,
            offset: u64,
            length: u64,
        ) -> MetaResult<Vec<ResolvedSliceSpan>>
    );
    forward_method!(
        fn remove_regular_file_graph(
            &self,
            ino: Ino,
            deletion_timestamp: Option<i64>,
        ) -> MetaResult<Vec<u64>>
    );
    forward_method!(fn next_object_id(&self) -> MetaResult<u64>);
    forward_method!(fn next_object_ids(&self, count: u32) -> MetaResult<Vec<u64>>);
    forward_method!(
        fn flush_regular_file_overlay_slices(
            &self,
            ino: Ino,
            chunk_slices: &[(ChunkId, Vec<SliceRecord>)],
        ) -> MetaResult<()>
    );
    forward_method!(fn has_local_regular_file_overlay(&self, ino: Ino) -> MetaResult<bool>);
    forward_method!(
        fn get_regular_file_overlay_object_ids(&self, ino: Ino) -> MetaResult<Vec<u64>>
    );
    forward_method!(
        fn get_regular_file_graph_object_usage(&self, ino: Ino) -> MetaResult<Vec<(u64, u64)>>
    );
    forward_method!(fn get_regular_file_chunk_ids(&self, ino: Ino) -> MetaResult<Vec<ChunkId>>);
    forward_method!(
        fn has_regular_file_overlay_object_if_matches(
            &self,
            ino: Ino,
            expected_epoch: u64,
            object_id: u64,
        ) -> MetaResult<bool>
    );
    forward_method!(
        fn regular_file_overlay_objects_if_match(
            &self,
            ino: Ino,
            expected_epoch: u64,
            object_ids: &[u64],
        ) -> MetaResult<Vec<u64>>
    );
    forward_method!(
        fn mark_regular_file_overlay_object_uploaded_if_matches(
            &self,
            ino: Ino,
            expected_epoch: u64,
            object_id: u64,
        ) -> MetaResult<bool>
    );
    forward_method!(
        fn mark_regular_file_overlay_objects_uploaded_if_match(
            &self,
            ino: Ino,
            expected_epoch: u64,
            object_ids: &[u64],
        ) -> MetaResult<Vec<u64>>
    );
    forward_method!(
        fn publish_regular_file_overlay_to_base_if_matches_batch(
            &self,
            requests: &[(Ino, u64)],
        ) -> MetaResult<Vec<bool>>
    );
    forward_method!(
        fn compact_fragmented_regular_file_chunks(&self, max_chunks: usize) -> MetaResult<usize>
    );
}

impl<M: ?Sized + MetaGc> MetaGc for RuntimeMetaHandle<M> {
    forward_method!(fn compact_local_storage(&self) -> MetaResult<LocalStorageCompactionResult>);
    forward_method!(
        fn local_storage_diagnostics(&self) -> MetaResult<Option<LocalStorageDiagnostics>>
    );
    forward_method!(
        fn add_pending_deletion(&self, object_id: u64, timestamp: i64) -> MetaResult<()>
    );
    forward_method!(
        fn add_pending_deletions(&self, entries: &[(u64, i64)]) -> MetaResult<()>
    );
    forward_method!(fn remove_pending_deletion(&self, object_id: u64) -> MetaResult<()>);
    forward_method!(fn get_pending_deletions(&self) -> MetaResult<Vec<(u64, i64)>>);
    forward_method!(fn get_pending_deletions_limited(&self, limit: usize) -> MetaResult<Vec<(u64, i64)>>);
    forward_method!(fn reconcile_pending_regular_file_recoveries(&self) -> MetaResult<()>);
    forward_method!(fn get_referenced_object_ids(&self) -> MetaResult<HashSet<u64>>);
    forward_method!(fn get_cache_referenced_object_ids(&self) -> MetaResult<HashSet<u64>>);
    forward_method!(fn get_local_cache_referenced_object_ids(&self) -> MetaResult<HashSet<u64>>);
    forward_method!(fn get_local_referenced_object_ids(&self) -> MetaResult<HashSet<u64>>);
}

impl<M: ?Sized + MetaRecovery> MetaRecovery for RuntimeMetaHandle<M> {
    forward_method!(fn recover_pending_creates(&self) -> MetaResult<Vec<Ino>>);
    forward_method!(
        fn add_pending_create(&self, record: &PendingCreateRecord) -> MetaResult<()>
    );
    forward_method!(fn remove_pending_create(&self, ino: Ino) -> MetaResult<()>);
    forward_method!(fn list_pending_creates(&self) -> MetaResult<Vec<PendingCreateRecord>>);
    forward_method!(fn append_undo_log(&self, record: &UndoLogRecord) -> MetaResult<()>);
    forward_method!(
        fn remove_undo_logs_for(&self, kind: UndoLogKind, ino: Ino) -> MetaResult<()>
    );
    forward_method!(fn list_undo_logs(&self) -> MetaResult<Vec<UndoLogRecord>>);
    forward_method!(fn recover_undo_logs(&self) -> MetaResult<Vec<Ino>>);
    forward_method!(
        fn add_deferred_delete(&self, record: &DeferredDeleteRecord) -> MetaResult<()>
    );
    forward_method!(fn remove_deferred_delete(&self, ino: Ino) -> MetaResult<()>);
    forward_method!(fn list_deferred_deletes(&self) -> MetaResult<Vec<DeferredDeleteRecord>>);
    forward_method!(
        fn finalize_orphan_inode(
            &self,
            ino: Ino,
            deletion_timestamp: i64,
        ) -> MetaResult<studiofs_meta::OrphanInodeFinalization>
    );
}

impl<M: ?Sized + MetaSymlink> MetaSymlink for RuntimeMetaHandle<M> {
    forward_method!(fn set_symlink_target(&self, ino: Ino, target: &[u8]) -> MetaResult<()>);
    forward_method!(fn get_symlink_target(&self, ino: Ino) -> MetaResult<Vec<u8>>);
}

impl<M: ?Sized + MetaXattr> MetaXattr for RuntimeMetaHandle<M> {
    forward_method!(
        fn get_xattr(&self, ino: Ino, name: &[u8]) -> MetaResult<Option<Vec<u8>>>
    );
    forward_method!(
        fn get_xattr_size(&self, ino: Ino, name: &[u8]) -> MetaResult<Option<usize>>
    );
    forward_method!(
        fn set_xattr(&self, ino: Ino, name: &[u8], value: &[u8], flags: u32) -> MetaResult<()>
    );
    forward_method!(fn remove_xattr(&self, ino: Ino, name: &[u8]) -> MetaResult<()>);
    forward_method!(fn list_xattrs(&self, ino: Ino) -> MetaResult<Vec<Vec<u8>>>);
}

impl<M: ?Sized + MetaAcl> MetaAcl for RuntimeMetaHandle<M> {
    forward_method!(
        fn set_acl_rule(
            &self,
            ino: Ino,
            principal: &str,
            access_level: AccessLevel,
        ) -> MetaResult<()>
    );
    forward_method!(fn remove_acl_rule(&self, ino: Ino, principal: &str) -> MetaResult<()>);
    forward_method!(
        fn get_acl_rules_batch(
            &self,
            inos: &[Ino],
            principal: &str,
        ) -> MetaResult<std::collections::HashMap<Ino, AccessLevel>>
    );
    forward_method!(
        fn get_acl_rule(
            &self,
            ino: Ino,
            principal: &str,
        ) -> MetaResult<Option<AccessLevel>>
    );
}

impl<M: ?Sized + MetaReplication> MetaReplication for RuntimeMetaHandle<M> {
    forward_method!(fn local_commit_generation(&self) -> Option<u64>);
    forward_method!(fn take_invalidation_batches(&self) -> Vec<studiofs_meta::coherence::InvalidationBatch>);
    forward_method!(fn check_consistency(&self) -> MetaResult<()>);
    forward_method!(fn flush_metadata(&self) -> MetaResult<()>);
    forward_method!(fn flush_local_metadata(&self) -> MetaResult<()>);
    forward_method!(fn sync_metadata(&self) -> MetaResult<()>);
    forward_method!(fn sync_local_metadata(&self) -> MetaResult<()>);
    forward_method!(fn note_active_open_inode(&self, ino: Ino));
    forward_method!(fn note_inactive_open_inode(&self, ino: Ino));
    forward_method!(fn note_open_handle(&self, ino: Ino, open: bool));
    forward_method!(fn sync_metadata_for_invalidation_poll(&self) -> MetaResult<()>);
    forward_method!(fn invalidation_sender_id(&self) -> Option<String>);
    forward_method!(
        fn metadata_invalidation_notifier(&self) -> Option<Arc<tokio::sync::Notify>>
    );
    forward_method!(
        fn metadata_invalidation_diagnostics(&self) -> MetadataInvalidationDiagnostics
    );
    forward_method!(
        fn metadata_checkpoint_freshness_diagnostics(
            &self,
        ) -> MetadataCheckpointFreshnessDiagnostics
    );
    forward_method!(fn metadata_coherence_progress(&self) -> MetadataCoherenceProgress);
    forward_method!(fn request_eager_flush(&self));
    forward_method!(fn metadata_version_token(&self) -> Option<String>);
    forward_method!(fn namespace_version_token(&self) -> Option<String>);
    forward_method!(fn replication_backlog(&self) -> MetadataReplicationBacklog);
    forward_method!(fn path_publication(&self, inos: &std::collections::HashSet<Ino>,end:u64) -> MetaResult<studiofs_meta::engine::PathPublication>);
    forward_method!(fn local_outbound_ack_snapshot(&self) -> Option<LocalOutboundAckSnapshot>);
    forward_method!(fn metadata_authority_status(&self) -> MetadataAuthorityStatus);
    forward_method!(fn pg_sync_status(&self) -> PgSyncStatus);
    forward_method!(fn pg_sync_diagnostics(&self) -> PgSyncDiagnostics);
    forward_method!(fn remote_metadata_size(&self) -> MetaResult<Option<u64>>);
    forward_method!(fn prepare_for_close(&self) -> MetaResult<()>);
}

/// Wrap a metadata principal in a local runtime handle that exposes the
/// `VfsMeta` bundle as a trait object.
///
/// This keeps `StudioVfs` internals on a narrowed bundle even when callers
/// still construct VFS from `Arc<dyn MetaEngine>`, and works around the lack of
/// trait-object upcasting from one dyn supertrait composition to another.
pub fn into_vfs_meta<M>(meta: Arc<M>) -> Arc<dyn VfsMeta>
where
    M: ?Sized + VfsMeta + 'static,
{
    Arc::new(RuntimeMetaHandle::new(meta))
}

/// Runtime adapter around sync metadata engines with async/sync execution helpers.
pub struct MetaExecutor<M: ?Sized> {
    backend: SyncMetaEngineAdapter<M>,
    activity: Arc<MetaExecutorActivity>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct MetaExecutorActivitySnapshot {
    /// Generation advanced by foreground operations that explicitly record activity.
    pub(crate) activity_generation: u64,
    /// In-flight operations currently holding a `MetaExecutor` activity guard.
    pub(crate) active_calls: usize,
}

#[derive(Default)]
struct MetaExecutorActivity {
    generation: AtomicU64,
    active_calls: AtomicUsize,
    idle: tokio::sync::Notify,
}

struct MetaExecutorActivityGuard(Arc<MetaExecutorActivity>);

impl MetaExecutorActivity {
    fn enter(self: &Arc<Self>) -> MetaExecutorActivityGuard {
        self.active_calls.fetch_add(1, Ordering::SeqCst);
        MetaExecutorActivityGuard(Arc::clone(self))
    }

    fn enter_activity(self: &Arc<Self>) -> MetaExecutorActivityGuard {
        self.generation.fetch_add(1, Ordering::SeqCst);
        self.enter()
    }

    fn record_activity(&self) {
        self.generation.fetch_add(1, Ordering::SeqCst);
    }

    fn snapshot(&self) -> MetaExecutorActivitySnapshot {
        MetaExecutorActivitySnapshot {
            activity_generation: self.generation.load(Ordering::SeqCst),
            active_calls: self.active_calls.load(Ordering::SeqCst),
        }
    }
}

impl Drop for MetaExecutorActivityGuard {
    fn drop(&mut self) {
        if self.0.active_calls.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}

impl<M: ?Sized> Clone for MetaExecutor<M> {
    fn clone(&self) -> Self {
        Self {
            backend: self.backend.clone(),
            activity: self.activity.clone(),
        }
    }
}

impl<M: ?Sized + Send + Sync + 'static> MetaExecutor<M> {
    /// Build a metadata executor backed by the provided engine reference.
    pub fn new(engine: Arc<M>) -> Self {
        Self {
            backend: SyncMetaEngineAdapter::new(engine),
            activity: Arc::default(),
        }
    }

    /// Return the synchronous metadata view from the adapter.
    pub fn sync_view(&self) -> Arc<M> {
        self.backend.sync_engine()
    }

    /// Return a synchronous metadata view and record foreground activity once.
    ///
    /// The returned view is not activity-guarded for the duration of its use.
    pub(crate) fn foreground_view(&self) -> Arc<M> {
        self.activity.record_activity();
        self.sync_view()
    }

    /// Snapshot foreground activity and all active metadata calls, including maintenance.
    pub(crate) fn activity_snapshot(&self) -> MetaExecutorActivitySnapshot {
        self.activity.snapshot()
    }

    /// Wait until no metadata call holds the engine, including blocking-pool
    /// calls whose awaiting task was aborted: `abort` does not cancel them.
    pub(crate) async fn wait_for_idle(&self) {
        loop {
            let notified = self.activity.idle.notified();
            let mut notified = std::pin::pin!(notified);
            notified.as_mut().enable();
            if self.activity.active_calls.load(Ordering::SeqCst) == 0 {
                return;
            }
            notified.await;
        }
    }

    /// Execute a metadata operation synchronously on the current thread.
    pub fn run_sync<T>(&self, operation: impl FnOnce(Arc<M>) -> MetaResult<T>) -> VfsResult<T> {
        let _activity = self.activity.enter_activity();
        operation(self.sync_view()).map_err(VfsError::Meta)
    }

    /// Run synchronous maintenance without recording foreground activity.
    pub(crate) fn run_sync_maintenance<T>(&self, operation: impl FnOnce(Arc<M>) -> T) -> T {
        let _activity = self.activity.enter();
        operation(self.sync_view())
    }

    /// Execute a metadata operation on the sync adapter from async context.
    pub async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(Arc<M>) -> MetaResult<T> + Send + 'static,
    ) -> VfsResult<T> {
        self.run_inner(operation, true).await
    }

    /// Execute worker maintenance without counting it as metadata activity.
    pub(crate) async fn run_maintenance<T: Send + 'static>(
        &self,
        operation: impl FnOnce(Arc<M>) -> MetaResult<T> + Send + 'static,
    ) -> VfsResult<T> {
        self.run_inner(operation, false).await
    }

    async fn run_inner<T: Send + 'static>(
        &self,
        operation: impl FnOnce(Arc<M>) -> MetaResult<T> + Send + 'static,
        records_activity: bool,
    ) -> VfsResult<T> {
        if records_activity {
            self.activity.record_activity();
        }
        // Count the call from submission so a queued or orphaned blocking
        // closure stays visible to shutdown until it releases the engine.
        let activity = self.activity.enter();
        execute_sync_meta(self.backend.clone(), move |engine| {
            let _activity = activity;
            operation(engine)
        })
        .await
        .map_err(VfsError::Join)?
        .map_err(VfsError::Meta)
    }
}

/// Result state for operations raced against timeout and cancellation.
pub enum TimeoutOrCancel<T> {
    /// Operation completed successfully with a value.
    Completed(T),
    /// Operation exceeded the configured timeout.
    TimedOut,
    /// Operation was cancelled before completion.
    Cancelled,
}

/// Single execution model for local cache I/O.
///
/// Local cache operations run inline on the active runtime worker after the
/// bridge boundary (WinFSP `spawn_wait` / FUSE `block_on`) has entered Tokio.
/// This avoids per-operation task handoffs for hot cache calls, while
/// heavyweight blocking calls (for example `sync_data`) stay isolated on the
/// blocking pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalCacheIoExecutionModel {
    /// Execute inline on the runtime worker, isolating blocking I/O where needed.
    InlineRuntimeWorkerWithBlockingIsolation,
}

impl LocalCacheIoExecutionModel {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InlineRuntimeWorkerWithBlockingIsolation => {
                "inline-runtime-worker-with-blocking-isolation"
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LocalCacheIoTiming {
    /// Nanoseconds spent in handoff/dispatch before backend IO starts.
    pub handoff_ns: u64,
    /// Nanoseconds spent performing backend cache IO itself.
    pub backend_io_ns: u64,
}

pub const fn cache_io_execution_model() -> LocalCacheIoExecutionModel {
    LocalCacheIoExecutionModel::InlineRuntimeWorkerWithBlockingIsolation
}

/// The closure must not be called from Tokio's `spawn_blocking` pool. Such
/// callers must use [`run_local_cache_io_blocking`] instead; Tokio does not
/// expose a reliable runtime API for distinguishing a blocking-pool thread
/// from a worker thread before calling `block_in_place`.
pub fn run_local_cache_io<T>(operation: impl FnOnce() -> T) -> (T, LocalCacheIoTiming) {
    let io_started = std::time::Instant::now();
    let result = if tokio::runtime::Handle::try_current()
        .is_ok_and(|handle| handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
    {
        // Foreground payload reads borrow the caller's output buffer and cannot
        // move to spawn_blocking. Mark the synchronous pread as blocking so
        // Tokio can replace this worker instead of stalling unrelated FUSE reads.
        task::block_in_place(operation)
    } else {
        operation()
    };
    let backend_io_ns = duration_to_nanos_u64(io_started.elapsed());
    (
        result,
        LocalCacheIoTiming {
            handoff_ns: 0,
            backend_io_ns,
        },
    )
}

/// Run a potentially blocking closure on Tokio's dedicated blocking pool and
/// propagate `JoinError` as `VfsError::Join`.
pub async fn run_blocking<T: Send + 'static>(
    operation: impl FnOnce() -> VfsResult<T> + Send + 'static,
) -> VfsResult<T> {
    task::spawn_blocking(operation)
        .await
        .map_err(VfsError::Join)?
}

/// Run local cache I/O on the blocking pool when the operation is
/// unavoidably blocking (for example fsync/maintenance), while still exposing
/// handoff-vs-IO timing split for observability.
pub async fn run_local_cache_io_blocking<T: Send + 'static>(
    operation: impl FnOnce() -> VfsResult<T> + Send + 'static,
) -> VfsResult<(T, LocalCacheIoTiming)> {
    let submitted_at = std::time::Instant::now();
    run_blocking(move || {
        let io_started_at = std::time::Instant::now();
        let handoff_ns = io_started_at
            .checked_duration_since(submitted_at)
            .unwrap_or_default()
            .into_nanos_saturating_u64();
        let result = operation();
        let backend_io_ns = io_started_at.elapsed().into_nanos_saturating_u64();
        result.map(|value| {
            (
                value,
                LocalCacheIoTiming {
                    handoff_ns,
                    backend_io_ns,
                },
            )
        })
    })
    .await
}

trait DurationNanosExt {
    fn into_nanos_saturating_u64(self) -> u64;
}

impl DurationNanosExt for std::time::Duration {
    fn into_nanos_saturating_u64(self) -> u64 {
        u64::try_from(self.as_nanos()).unwrap_or(u64::MAX)
    }
}

fn duration_to_nanos_u64(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// Run a metadata closure on the blocking pool.
pub async fn run_meta<M: ?Sized + Send + Sync + 'static, T: Send + 'static>(
    engine: MetaExecutor<M>,
    operation: impl FnOnce(Arc<M>) -> MetaResult<T> + Send + 'static,
) -> VfsResult<T> {
    engine.run(operation).await
}

/// Run a metadata closure on the blocking pool without counting it as foreground activity.
pub(crate) async fn run_meta_maintenance<M: ?Sized + Send + Sync + 'static, T: Send + 'static>(
    engine: MetaExecutor<M>,
    operation: impl FnOnce(Arc<M>) -> MetaResult<T> + Send + 'static,
) -> VfsResult<T> {
    engine.run_maintenance(operation).await
}

/// Race an async operation against timeout and cancellation.
pub async fn run_with_timeout_or_cancel<T>(
    cancel_token: &CancellationToken,
    timeout: Duration,
    operation: impl std::future::Future<Output = T>,
) -> TimeoutOrCancel<T> {
    tokio::select! {
        _ = cancel_token.cancelled() => TimeoutOrCancel::Cancelled,
        result = tokio::time::timeout(timeout, operation) => {
            match result {
                Ok(value) => TimeoutOrCancel::Completed(value),
                Err(_) => TimeoutOrCancel::TimedOut,
            }
        }
    }
}

/// Sleep unless cancellation is requested first.
pub async fn sleep_or_cancel(cancel_token: &CancellationToken, delay: Duration) -> bool {
    tokio::select! {
        _ = cancel_token.cancelled() => false,
        _ = tokio::time::sleep(delay) => true,
    }
}

#[cfg(test)]
mod tests {
    use super::{MetaExecutor, cache_io_execution_model, into_vfs_meta, run_local_cache_io};
    use std::sync::Arc;
    use std::time::Duration;
    use studiofs_meta::{FormatInfo, MetaError, MetaFormat, MetaGc, RedbMetaEngine};

    #[test]
    fn cache_io_execution_model_is_inline_runtime_worker() {
        assert_eq!(
            cache_io_execution_model().as_str(),
            "inline-runtime-worker-with-blocking-isolation"
        );
    }

    #[test]
    fn run_local_cache_io_reports_zero_handoff() {
        let (value, timing) = run_local_cache_io(|| 42usize);
        assert_eq!(value, 42);
        assert_eq!(timing.handoff_ns, 0);
    }

    #[test]
    fn run_local_cache_io_does_not_starve_single_runtime_worker() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_time()
            .build()
            .expect("build single-worker runtime");

        runtime.block_on(async {
            let slow_read = tokio::spawn(async {
                run_local_cache_io(|| std::thread::sleep(Duration::from_millis(150)));
            });
            let (timer_tx, timer_rx) = std::sync::mpsc::channel();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(10)).await;
                timer_tx.send(()).expect("test receiver remains live");
            });

            timer_rx
                .recv_timeout(Duration::from_millis(75))
                .expect("local cache I/O must not starve unrelated runtime work");
            slow_read.await.expect("slow local-cache task should join");
        });
    }

    #[test]
    fn meta_executor_run_sync_reads_from_narrow_sync_engine() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let path = temp.path().join("meta.redb");
        let engine = Arc::new(RedbMetaEngine::open(&path).expect("open redb"));
        let info = FormatInfo::new(
            "runtime-meta".to_string(),
            "runtime-meta-uuid".to_string(),
            studiofs_meta::FormatInfoDataStore {
                endpoint: "http://127.0.0.1:9000".to_string(),
                bucket: "runtime-meta-bucket".to_string(),
                access_key: "runtime-access-key".to_string(),
                secret_key: "runtime-secret-key".to_string(),
                region: String::new(),
            },
            4,
        )
        .expect("generate format info");
        engine.set_format_info(&info).expect("set format info");

        let narrow: Arc<dyn MetaFormat> = engine;
        let executor = MetaExecutor::new(narrow);
        let observed = executor
            .run_sync(|meta| meta.get_format_info().map(|format| format.name))
            .expect("sync metadata call");

        assert_eq!(observed, "runtime-meta");
    }

    #[test]
    fn runtime_meta_handle_forwards_local_metadata_compaction() {
        let temp = studiofs_test_support::workspace_target_tempdir("runtime-meta-compact-");
        let path = temp.path().join("meta.redb");
        let engine = Arc::new(RedbMetaEngine::open(&path).expect("open redb"));
        let meta = into_vfs_meta(Arc::clone(&engine));

        let outcome = meta
            .compact_local_storage()
            .expect("compact local metadata storage");
        let diagnostics = engine
            .local_storage_diagnostics()
            .expect("read local storage diagnostics")
            .expect("redb diagnostics are available");

        assert_eq!(diagnostics.compaction_attempts, 1);
        assert_eq!(diagnostics.last_compaction_result, Some(outcome));
    }

    #[test]
    fn runtime_meta_handle_forwards_batched_overlay_upload_marks() {
        use studiofs_meta::schema::{
            ChunkId, PayloadRef, PayloadRefState, SliceId, SliceOrder, SliceRange, SliceRecord,
        };
        use studiofs_meta::types::ROOT_INO;
        use studiofs_meta::{MetaEngine, MetaEvent, MetaFsOps};

        let temp = studiofs_test_support::workspace_target_tempdir("runtime-meta-upload-batch-");
        let engine = Arc::new(RedbMetaEngine::open(temp.path().join("meta.redb")).expect("redb"));
        engine.init_root(0, 0).expect("init root");
        let mut attr = engine
            .create_file(ROOT_INO, b"batched-upload-marks.bin", 0, 0, 0o644)
            .expect("create file");
        attr.content_epoch = 7;
        attr.size = 8192;
        let slices = [(0, 4096, 81_001), (4096, 8192, 81_002)]
            .into_iter()
            .map(|(start, end, object_id)| SliceRecord {
                slice_id: SliceId::default(),
                order: SliceOrder::default(),
                range: SliceRange::new(start, end).expect("slice range"),
                payload: Some(PayloadRef::new_partial(object_id, 4096)),
                payload_state: PayloadRefState::LocalOnly,
            })
            .collect();
        engine
            .flush_regular_file_overlay_slices_with_attr(
                attr.ino,
                &[(ChunkId(0), slices)],
                Some(&attr),
            )
            .expect("flush overlay");
        let overlay_events = || {
            engine
                .read_events_range(0, u64::MAX)
                .expect("read event log")
                .into_iter()
                .filter(|event| {
                    matches!(event, MetaEvent::SetRegularFileOverlaySlices { ino, .. } if *ino == attr.ino)
                })
                .count()
        };
        let before = overlay_events();

        let marked = into_vfs_meta(Arc::clone(&engine))
            .mark_regular_file_overlay_objects_uploaded_if_match(attr.ino, 7, &[81_001, 81_002])
            .expect("batch mark uploaded");

        assert_eq!(marked, vec![81_001, 81_002]);
        assert_eq!(
            overlay_events() - before,
            1,
            "one batch must mark both objects in one metadata transaction"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn meta_executor_run_maps_meta_errors() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let path = temp.path().join("meta.redb");
        let engine = Arc::new(RedbMetaEngine::open(&path).expect("open redb"));
        let info = FormatInfo::new(
            "runtime-meta".to_string(),
            "runtime-meta-uuid".to_string(),
            studiofs_meta::FormatInfoDataStore {
                endpoint: "http://127.0.0.1:9000".to_string(),
                bucket: "runtime-meta-bucket".to_string(),
                access_key: "runtime-access-key".to_string(),
                secret_key: "runtime-secret-key".to_string(),
                region: String::new(),
            },
            4,
        )
        .expect("generate format info");
        engine.set_format_info(&info).expect("set format info");

        let executor = MetaExecutor::new(into_vfs_meta(engine));
        let err = executor
            .run::<()>(|_| Err(MetaError::Storage("boom".to_string())))
            .await
            .expect_err("metadata error must bubble");

        match err {
            super::super::VfsError::Meta(MetaError::Storage(message)) => {
                assert_eq!(message, "boom")
            }
            other => panic!("unexpected error: {other:?}"),
        }
    }

    // Aborting the awaiting task does not cancel spawn_blocking work,
    // so shutdown must keep waiting for the orphaned call that still owns redb.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn meta_executor_wait_for_idle_covers_call_orphaned_by_task_abort() {
        let temp = studiofs_test_support::workspace_target_tempdir("runtime-meta-orphan-");
        let path = temp.path().join("meta.redb");
        let engine = Arc::new(RedbMetaEngine::open(&path).expect("open redb"));
        let executor = MetaExecutor::new(into_vfs_meta(engine));

        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let running_executor = executor.clone();
        let running = tokio::spawn(async move {
            running_executor
                .run_maintenance(move |_| {
                    started_tx.send(()).expect("test receiver remains live");
                    release_rx
                        .recv_timeout(Duration::from_secs(5))
                        .expect("test releases metadata operation");
                    Ok::<(), MetaError>(())
                })
                .await
        });
        started_rx.await.expect("metadata operation started");
        running.abort();
        assert!(running.await.expect_err("task is aborted").is_cancelled());

        let mut idle = std::pin::pin!(executor.wait_for_idle());
        assert!(
            futures::poll!(idle.as_mut()).is_pending(),
            "orphaned blocking metadata call must keep the executor busy"
        );
        release_tx.send(()).expect("metadata operation is blocked");
        tokio::time::timeout(Duration::from_secs(5), idle)
            .await
            .expect("executor becomes idle after the orphaned call returns");
        assert_eq!(executor.activity_snapshot().active_calls, 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn meta_executor_run_records_completed_metadata_activity() {
        let temp = studiofs_test_support::workspace_target_tempdir("runtime-meta-activity-");
        let path = temp.path().join("meta.redb");
        let engine = Arc::new(RedbMetaEngine::open(&path).expect("open redb"));
        let executor = MetaExecutor::new(into_vfs_meta(engine));

        super::run_meta_maintenance(executor.clone(), |_| Ok::<(), MetaError>(()))
            .await
            .expect("maintenance operation");
        executor.run_sync_maintenance(|engine| engine.replication_backlog());
        assert_eq!(executor.activity_snapshot().activity_generation, 0);
        assert_eq!(executor.activity_snapshot().active_calls, 0);

        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let running_executor = executor.clone();
        let running = tokio::spawn(async move {
            running_executor
                .run(move |_| {
                    started_tx.send(()).expect("test receiver remains live");
                    release_rx
                        .recv_timeout(Duration::from_secs(5))
                        .expect("test releases metadata operation");
                    Ok::<(), MetaError>(())
                })
                .await
        });

        started_rx.await.expect("metadata operation started");
        let active = executor.activity_snapshot();
        assert_eq!(active.activity_generation, 1);
        assert_eq!(active.active_calls, 1);
        release_tx.send(()).expect("metadata operation is blocked");
        running
            .await
            .expect("metadata task joins")
            .expect("metadata operation succeeds");

        executor
            .run(|_| Ok::<(), MetaError>(()))
            .await
            .expect("metadata operation");

        let activity = executor.activity_snapshot();
        assert_eq!(activity.activity_generation, 2);
        assert_eq!(activity.active_calls, 0);
    }
}
