use super::{PendingMutationHint, PgMetaEngine};
use crate::engine::{
    DeferredDeleteRecord, LocalStorageCompactionResult, LocalStorageDiagnostics, MetaAcl,
    MetaEngine, MetaFormat, MetaFsOps, MetaGc, MetaInodes, MetaNamespace, MetaPayloadObjects,
    MetaRecovery, MetaReplication, MetaResult, MetaSymlink, MetaXattr, NamespaceMutation,
    PendingCreateRecord, UndoLogKind, UndoLogRecord,
};
use crate::types::*;
use std::collections::HashSet;
use std::sync::{Arc, Weak};

impl MetaFormat for PgMetaEngine {
    fn set_format_info(&self, info: &FormatInfo) -> MetaResult<()> {
        self.local.set_format_info(info)
    }

    fn get_format_info(&self) -> MetaResult<FormatInfo> {
        self.local.get_format_info()
    }
}

impl MetaInodes for PgMetaEngine {
    fn get_counter(&self, name: &str) -> MetaResult<u64> {
        self.local.get_counter(name)
    }

    fn incr_counter(&self, name: &str, delta: u64) -> MetaResult<u64> {
        self.mutate(|local| local.incr_counter(name, delta))
    }

    fn decr_counter(&self, name: &str, delta: u64) -> MetaResult<u64> {
        self.mutate(|local| local.decr_counter(name, delta))
    }

    fn set_counter(&self, name: &str, value: u64) -> MetaResult<()> {
        self.mutate(|local| local.set_counter(name, value))
    }

    fn next_inode(&self) -> MetaResult<Ino> {
        self.allocate_id(true)
    }

    fn next_inode_ids(&self, count: u32) -> MetaResult<Vec<Ino>> {
        self.allocate_inode_ids(count)
    }

    fn get_attr(&self, ino: Ino) -> MetaResult<InodeAttr> {
        self.local.get_attr(ino)
    }

    fn path_snapshot(&self) -> MetaResult<Box<dyn crate::engine::PathReadSnapshot>> {
        self.local.open_path_snapshot(true)
    }

    fn inode_sync_evidence(
        &self,
        ino: Ino,
        include_objects: bool,
    ) -> MetaResult<crate::engine::InodeSyncEvidence> {
        self.local
            .read_inode_sync_evidence(ino, include_objects, true)
    }

    fn get_inode_lifecycle(&self, ino: Ino) -> MetaResult<Option<InodeLifecycleRecord>> {
        self.local.get_inode_lifecycle(ino)
    }

    fn list_inode_lifecycles(&self) -> MetaResult<Vec<InodeLifecycleRecord>> {
        self.local.list_inode_lifecycles()
    }

    fn get_attrs_batch(&self, inos: &[Ino]) -> MetaResult<Vec<InodeAttr>> {
        self.local.get_attrs_batch(inos)
    }

    fn set_attr(&self, attr: &InodeAttr) -> MetaResult<()> {
        self.mutate(|local| local.set_attr(attr))
    }

    fn remove_attr(&self, ino: Ino) -> MetaResult<()> {
        self.mutate_with_hint(
            |local| local.remove_attr(ino),
            |_| PendingMutationHint::Unknown,
        )
    }

    fn list_inode_attrs(&self) -> MetaResult<Vec<InodeAttr>> {
        self.local.list_inode_attrs()
    }

    fn logical_usage(&self, pending: &std::collections::HashMap<Ino, u64>) -> MetaResult<u128> {
        self.local.logical_usage(pending)
    }

    fn list_inode_ids_after(&self, after: Option<Ino>, limit: usize) -> MetaResult<Vec<Ino>> {
        self.local.list_inode_ids_after(after, limit)
    }
}

impl MetaNamespace for PgMetaEngine {
    fn lookup(&self, parent: Ino, name: &[u8]) -> MetaResult<DirEntryValue> {
        self.local.lookup(parent, name)
    }

    fn readdir(&self, parent: Ino) -> MetaResult<Vec<DirEntry>> {
        self.local.readdir(parent)
    }

    fn has_authoritative_binding(&self, ino: Ino) -> MetaResult<bool> {
        self.local.has_authoritative_binding(ino)
    }

    fn entry_bindings_for_inode(&self, ino: Ino) -> MetaResult<Vec<(Ino, Vec<u8>)>> {
        self.local.entry_bindings_for_inode(ino)
    }

    fn add_entry(&self, parent: Ino, name: &[u8], entry: &DirEntryValue) -> MetaResult<()> {
        self.mutate(|local| local.add_entry(parent, name, entry))
    }

    fn remove_entry(&self, parent: Ino, name: &[u8]) -> MetaResult<DirEntryValue> {
        self.mutate(|local| local.remove_entry(parent, name))
    }

    fn remove_entry_if_matches(
        &self,
        parent: Ino,
        name: &[u8],
        expected_ino: Ino,
    ) -> MetaResult<Option<DirEntryValue>> {
        self.mutate(|local| local.remove_entry_if_matches(parent, name, expected_ino))
    }

    fn remove_dangling_entry_if_matches(
        &self,
        parent: Ino,
        name: &[u8],
        expected_ino: Ino,
    ) -> MetaResult<Option<DirEntryValue>> {
        self.mutate(|local| local.remove_dangling_entry_if_matches(parent, name, expected_ino))
    }
}

impl MetaFsOps for PgMetaEngine {
    fn apply_namespace_mutations(
        &self,
        mutations: &[NamespaceMutation],
    ) -> MetaResult<Vec<InodeAttr>> {
        let hint = if !mutations.is_empty()
            && mutations
                .iter()
                .all(|mutation| matches!(mutation, NamespaceMutation::CreateFile { .. }))
        {
            PendingMutationHint::LocalOnly
        } else {
            PendingMutationHint::Unknown
        };
        self.mutate_with_hint(
            |local| local.apply_namespace_mutations(mutations),
            move |_| hint,
        )
    }

    fn create_file(
        &self,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> MetaResult<InodeAttr> {
        let ino = self.next_inode()?;
        self.mutate_with_hint(
            |local| local.create_file_with_ino(ino, parent, name, uid, gid, mode),
            |_| PendingMutationHint::LocalOnly,
        )
    }

    fn create_file_with_ino(
        &self,
        ino: Ino,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> MetaResult<InodeAttr> {
        self.mutate_with_hint(
            |local| local.create_file_with_ino(ino, parent, name, uid, gid, mode),
            |_| PendingMutationHint::LocalOnly,
        )
    }

    fn create_dir(
        &self,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> MetaResult<InodeAttr> {
        let ino = self.next_inode()?;
        self.mutate(|local| local.create_dir_with_ino(ino, parent, name, uid, gid, mode))
    }

    fn create_dir_with_ino(
        &self,
        ino: Ino,
        parent: Ino,
        name: &[u8],
        uid: u32,
        gid: u32,
        mode: u16,
    ) -> MetaResult<InodeAttr> {
        self.mutate(|local| local.create_dir_with_ino(ino, parent, name, uid, gid, mode))
    }

    fn unlink(&self, parent: Ino, name: &[u8]) -> MetaResult<InodeAttr> {
        self.mutate_with_hint(
            |local| local.unlink(parent, name),
            |attr| {
                if attr.is_unpublished_empty_draft() {
                    PendingMutationHint::LocalOnlyDeletion
                } else {
                    PendingMutationHint::Unknown
                }
            },
        )
    }

    fn unlink_open_handle(&self, parent: Ino, name: &[u8]) -> MetaResult<InodeAttr> {
        self.mutate_with_hint(
            |local| local.unlink_open_handle(parent, name),
            |attr| {
                if attr.is_unpublished_empty_draft() {
                    PendingMutationHint::LocalOnlyDeletion
                } else {
                    PendingMutationHint::Unknown
                }
            },
        )
    }

    fn rmdir_returning_removed(
        &self,
        parent: Ino,
        name: &[u8],
        expected_ino: Option<Ino>,
    ) -> MetaResult<Option<(Ino, Option<InodeAttr>)>> {
        self.mutate(|local| local.rmdir_returning_removed(parent, name, expected_ino))
    }

    fn rename_atomic(
        &self,
        parent: Ino,
        name: &[u8],
        new_parent: Ino,
        new_name: &[u8],
        replace_if_exists: bool,
        retain_displaced_inode: bool,
    ) -> MetaResult<RenameAtomicResult> {
        self.mutate(|local| {
            local.rename_atomic(
                parent,
                name,
                new_parent,
                new_name,
                replace_if_exists,
                retain_displaced_inode,
            )
        })
    }

    fn rename(&self, parent: Ino, name: &[u8], new_parent: Ino, new_name: &[u8]) -> MetaResult<()> {
        self.mutate(|local| local.rename(parent, name, new_parent, new_name))
    }

    fn link_atomic(&self, ino: Ino, new_parent: Ino, new_name: &[u8]) -> MetaResult<InodeAttr> {
        self.mutate(|local| local.link_atomic(ino, new_parent, new_name))
    }

    fn link(&self, ino: Ino, new_parent: Ino, new_name: &[u8]) -> MetaResult<InodeAttr> {
        self.mutate(|local| local.link(ino, new_parent, new_name))
    }

    fn create_symlink(
        &self,
        parent: Ino,
        name: &[u8],
        target: &[u8],
        uid: u32,
        gid: u32,
    ) -> MetaResult<InodeAttr> {
        let ino = self.next_inode()?;
        self.mutate(|local| local.create_symlink_with_ino(ino, parent, name, target, uid, gid))
    }
}

impl MetaPayloadObjects for PgMetaEngine {
    fn lookup_regular_file_chunk_slices(
        &self,
        ino: Ino,
        chunk_id: ChunkId,
        chunk_range: SliceRange,
    ) -> MetaResult<Vec<ResolvedSliceSpan>> {
        self.local
            .lookup_regular_file_chunk_slices(ino, chunk_id, chunk_range)
    }

    fn lookup_regular_file_slices(
        &self,
        ino: Ino,
        offset: u64,
        length: u64,
    ) -> MetaResult<Vec<ResolvedSliceSpan>> {
        self.local.lookup_regular_file_slices(ino, offset, length)
    }

    fn lookup_regular_file_stored_slices(
        &self,
        ino: Ino,
        offset: u64,
        length: u64,
    ) -> MetaResult<Vec<ResolvedSliceSpan>> {
        self.local
            .lookup_regular_file_stored_slices(ino, offset, length)
    }

    fn remove_regular_file_graph(
        &self,
        ino: Ino,
        deletion_timestamp: Option<i64>,
    ) -> MetaResult<Vec<u64>> {
        self.mutate_with_hint(
            |local| local.remove_regular_file_graph(ino, deletion_timestamp),
            |_| PendingMutationHint::Unknown,
        )
    }

    fn next_object_id(&self) -> MetaResult<u64> {
        self.allocate_id(false)
    }

    fn next_object_ids(&self, count: u32) -> MetaResult<Vec<u64>> {
        self.allocate_object_ids(count)
    }

    fn flush_regular_file_overlay_slices(
        &self,
        ino: Ino,
        chunk_slices: &[(ChunkId, Vec<crate::schema::SliceRecord>)],
    ) -> MetaResult<()> {
        self.mutate(|local| local.flush_regular_file_overlay_slices(ino, chunk_slices))
    }

    fn has_local_regular_file_overlay(&self, ino: Ino) -> MetaResult<bool> {
        self.local.has_local_regular_file_overlay(ino)
    }

    fn get_regular_file_overlay_object_ids(&self, ino: Ino) -> MetaResult<Vec<u64>> {
        self.local.get_regular_file_overlay_object_ids(ino)
    }

    fn get_regular_file_chunk_ids(&self, ino: Ino) -> MetaResult<Vec<ChunkId>> {
        self.local.get_regular_file_chunk_ids(ino)
    }

    fn get_regular_file_graph_object_usage(&self, ino: Ino) -> MetaResult<Vec<(u64, u64)>> {
        self.local.get_regular_file_graph_object_usage(ino)
    }

    fn has_regular_file_overlay_object_if_matches(
        &self,
        ino: Ino,
        expected_epoch: u64,
        object_id: u64,
    ) -> MetaResult<bool> {
        self.local
            .has_regular_file_overlay_object_if_matches(ino, expected_epoch, object_id)
    }

    fn regular_file_overlay_objects_if_match(
        &self,
        ino: Ino,
        expected_epoch: u64,
        object_ids: &[u64],
    ) -> MetaResult<Vec<u64>> {
        self.local
            .regular_file_overlay_objects_if_match(ino, expected_epoch, object_ids)
    }

    fn mark_regular_file_overlay_object_uploaded_if_matches(
        &self,
        ino: Ino,
        expected_epoch: u64,
        object_id: u64,
    ) -> MetaResult<bool> {
        self.mark_regular_file_overlay_objects_uploaded_if_match(ino, expected_epoch, &[object_id])
            .map(|marked| marked.contains(&object_id))
    }

    fn mark_regular_file_overlay_objects_uploaded_if_match(
        &self,
        ino: Ino,
        expected_epoch: u64,
        object_ids: &[u64],
    ) -> MetaResult<Vec<u64>> {
        let result = self.mutate(|local| {
            local.mark_regular_file_overlay_objects_uploaded_if_match(
                ino,
                expected_epoch,
                object_ids,
            )
        });
        if matches!(result, Ok(ref marked) if !marked.is_empty()) {
            self.local_journal().request_pending_flush();
        }
        result
    }

    fn publish_regular_file_overlay_to_base_if_matches_batch(
        &self,
        requests: &[(Ino, u64)],
    ) -> MetaResult<Vec<bool>> {
        let result = self
            .mutate(|local| local.publish_regular_file_overlay_to_base_if_matches_batch(requests));
        if matches!(result, Ok(ref published) if published.iter().any(|value| *value)) {
            self.request_eager_flush();
        }
        result
    }

    fn compact_fragmented_regular_file_chunks(&self, max_chunks: usize) -> MetaResult<usize> {
        let result = self.mutate(|local| local.compact_fragmented_regular_file_chunks(max_chunks));
        if matches!(result, Ok(count) if count > 0) {
            self.local_journal().request_pending_flush();
        }
        result
    }
}

impl MetaGc for PgMetaEngine {
    fn reconcile_pending_regular_file_recoveries(&self) -> MetaResult<()> {
        self.local.reconcile_pending_regular_file_recoveries()
    }

    fn compact_local_storage(&self) -> MetaResult<LocalStorageCompactionResult> {
        self.local.compact_local_storage()
    }

    fn local_storage_diagnostics(&self) -> MetaResult<Option<LocalStorageDiagnostics>> {
        self.local.local_storage_diagnostics()
    }

    fn add_pending_deletion(&self, object_id: u64, timestamp: i64) -> MetaResult<()> {
        self.mutate(|local| local.add_pending_deletion(object_id, timestamp))
    }

    fn add_pending_deletions(&self, entries: &[(u64, i64)]) -> MetaResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        self.mutate(|local| local.add_pending_deletions(entries))
    }

    fn remove_pending_deletion(&self, object_id: u64) -> MetaResult<()> {
        self.mutate(|local| local.remove_pending_deletion(object_id))
    }

    fn get_pending_deletions(&self) -> MetaResult<Vec<(u64, i64)>> {
        self.local.get_pending_deletions()
    }

    fn get_pending_deletions_limited(&self, limit: usize) -> MetaResult<Vec<(u64, i64)>> {
        self.local.get_pending_deletions_limited(limit)
    }

    fn get_referenced_object_ids(&self) -> MetaResult<HashSet<u64>> {
        let mut referenced = self.local.get_referenced_object_ids()?;
        referenced.extend(self.load_pg_current_reference_object_ids()?);
        Ok(referenced)
    }

    fn get_cache_referenced_object_ids(&self) -> MetaResult<HashSet<u64>> {
        let mut referenced = self.local.get_local_cache_referenced_object_ids()?;
        referenced.extend(self.load_pg_current_reference_object_ids()?);
        Ok(referenced)
    }

    fn get_local_cache_referenced_object_ids(&self) -> MetaResult<HashSet<u64>> {
        self.local.get_local_cache_referenced_object_ids()
    }

    fn get_local_referenced_object_ids(&self) -> MetaResult<HashSet<u64>> {
        self.local.get_local_referenced_object_ids()
    }
}

impl MetaRecovery for PgMetaEngine {
    fn add_deferred_delete(&self, record: &DeferredDeleteRecord) -> MetaResult<()> {
        self.mutate(|local| local.add_deferred_delete(record))
    }

    fn remove_deferred_delete(&self, ino: Ino) -> MetaResult<()> {
        self.mutate(|local| local.remove_deferred_delete(ino))
    }

    fn list_deferred_deletes(&self) -> MetaResult<Vec<DeferredDeleteRecord>> {
        self.local.list_deferred_deletes()
    }

    fn finalize_orphan_inode(
        &self,
        ino: Ino,
        deletion_timestamp: i64,
    ) -> MetaResult<crate::engine::OrphanInodeFinalization> {
        // Shared authority can still reject an unacknowledged retained child purge.
        self.mutate_with_hint(
            |local| {
                local.finalize_orphan_inode_guarded(
                    ino,
                    deletion_timestamp,
                    Some(&mut Default::default()),
                )
            },
            |_| PendingMutationHint::Unknown,
        )
    }

    fn recover_pending_creates(&self) -> MetaResult<Vec<Ino>> {
        self.mutate(|local| local.recover_pending_creates())
    }

    fn add_pending_create(&self, record: &PendingCreateRecord) -> MetaResult<()> {
        self.mutate(|local| local.add_pending_create(record))
    }

    fn remove_pending_create(&self, ino: Ino) -> MetaResult<()> {
        self.mutate(|local| local.remove_pending_create(ino))
    }

    fn list_pending_creates(&self) -> MetaResult<Vec<PendingCreateRecord>> {
        self.local.list_pending_creates()
    }

    fn recover_undo_logs(&self) -> MetaResult<Vec<Ino>> {
        self.mutate(|local| local.recover_undo_logs_guarded(true))
    }

    fn append_undo_log(&self, record: &UndoLogRecord) -> MetaResult<()> {
        self.mutate(|local| local.append_undo_log(record))
    }

    fn remove_undo_logs_for(&self, kind: UndoLogKind, ino: Ino) -> MetaResult<()> {
        self.mutate(|local| local.remove_undo_logs_for(kind, ino))
    }

    fn list_undo_logs(&self) -> MetaResult<Vec<UndoLogRecord>> {
        self.local.list_undo_logs()
    }
}

impl MetaSymlink for PgMetaEngine {
    fn set_symlink_target(&self, ino: Ino, target: &[u8]) -> MetaResult<()> {
        self.mutate(|local| local.set_symlink_target(ino, target))
    }

    fn get_symlink_target(&self, ino: Ino) -> MetaResult<Vec<u8>> {
        self.local.get_symlink_target(ino)
    }
}

impl MetaXattr for PgMetaEngine {
    fn get_xattr(&self, ino: Ino, name: &[u8]) -> MetaResult<Option<Vec<u8>>> {
        self.local.get_xattr(ino, name)
    }

    fn get_xattr_size(&self, ino: Ino, name: &[u8]) -> MetaResult<Option<usize>> {
        self.local.get_xattr_size(ino, name)
    }

    fn set_xattr(&self, ino: Ino, name: &[u8], value: &[u8], flags: u32) -> MetaResult<()> {
        self.mutate_with_hint(
            |local| local.set_xattr(ino, name, value, flags),
            |_| PendingMutationHint::Xattr,
        )
    }

    fn remove_xattr(&self, ino: Ino, name: &[u8]) -> MetaResult<()> {
        self.mutate_with_hint(
            |local| local.remove_xattr(ino, name),
            |_| PendingMutationHint::Xattr,
        )
    }

    fn list_xattrs(&self, ino: Ino) -> MetaResult<Vec<Vec<u8>>> {
        self.local.list_xattrs(ino)
    }
}

impl MetaAcl for PgMetaEngine {
    fn set_acl_rule(&self, ino: Ino, principal: &str, access_level: AccessLevel) -> MetaResult<()> {
        self.mutate(|local| local.set_acl_rule(ino, principal, access_level))
    }

    fn remove_acl_rule(&self, ino: Ino, principal: &str) -> MetaResult<()> {
        self.mutate(|local| local.remove_acl_rule(ino, principal))
    }

    fn get_acl_rule(&self, ino: Ino, principal: &str) -> MetaResult<Option<AccessLevel>> {
        self.local.get_acl_rule(ino, principal)
    }

    fn get_acl_rules_batch(
        &self,
        inos: &[Ino],
        principal: &str,
    ) -> MetaResult<std::collections::HashMap<Ino, AccessLevel>> {
        self.local.get_acl_rules_batch(inos, principal)
    }
}

impl MetaEngine for PgMetaEngine {
    fn register_shared_s3_credentials_observer(
        &self,
        observer: crate::engine::SharedS3CredentialsObserver,
    ) {
        let mut registered = self
            .shared_s3_credentials_observer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Ok(format) = self.local.get_format_info() {
            observer(&format.access_key, &format.secret_key);
        }
        *registered = Some(observer);
    }

    fn retained_store(&self) -> Option<&dyn crate::trash::MetaRetainedStore> {
        Some(self)
    }
    fn snapshot_job_store(&self) -> Option<Arc<dyn crate::snapshot_ports::SnapshotJobStore>> {
        #[cfg(feature = "redis")]
        if let Some(adapter) = self.backend.redis_adapter() {
            return Some(Arc::new(
                crate::redis_engine::snapshots::backend::RedisSnapshotBackend::new(
                    Arc::clone(adapter),
                    self.volume_id,
                ),
            ));
        }
        self.self_weak
            .get()
            .and_then(Weak::upgrade)
            .map(|engine| engine as Arc<dyn crate::snapshot_ports::SnapshotJobStore>)
    }

    fn snapshot_source_reader(
        &self,
    ) -> Option<Arc<dyn crate::snapshot_ports::SnapshotSourceReader>> {
        #[cfg(feature = "redis")]
        if let Some(adapter) = self.backend.redis_adapter() {
            return Some(Arc::new(
                crate::redis_engine::snapshots::backend::RedisSnapshotBackend::new(
                    Arc::clone(adapter),
                    self.volume_id,
                ),
            ));
        }
        self.self_weak
            .get()
            .and_then(Weak::upgrade)
            .map(|engine| engine as Arc<dyn crate::snapshot_ports::SnapshotSourceReader>)
    }

    fn snapshot_mount_store(&self) -> Option<Arc<dyn crate::snapshot_ports::SnapshotMountStore>> {
        #[cfg(feature = "redis")]
        if let Some(adapter) = self.backend.redis_adapter() {
            return Some(Arc::new(
                crate::redis_engine::snapshots::backend::RedisSnapshotBackend::new(
                    Arc::clone(adapter),
                    self.volume_id,
                ),
            ));
        }
        self.self_weak
            .get()
            .and_then(Weak::upgrade)
            .map(|engine| engine as Arc<dyn crate::snapshot_ports::SnapshotMountStore>)
    }

    fn snapshot_cleanup_store(
        &self,
    ) -> Option<Arc<dyn crate::snapshot_ports::SnapshotCleanupStore>> {
        #[cfg(feature = "redis")]
        if let Some(adapter) = self.backend.redis_adapter() {
            return Some(Arc::new(
                crate::redis_engine::snapshots::backend::RedisSnapshotBackend::new(
                    Arc::clone(adapter),
                    self.volume_id,
                ),
            ));
        }
        self.self_weak
            .get()
            .and_then(Weak::upgrade)
            .map(|engine| engine as Arc<dyn crate::snapshot_ports::SnapshotCleanupStore>)
    }

    fn snapshot_policy_store(&self) -> Option<Arc<dyn crate::snapshot_ports::SnapshotPolicyStore>> {
        #[cfg(feature = "redis")]
        if let Some(adapter) = self.backend.redis_adapter() {
            return Some(Arc::new(
                crate::redis_engine::snapshots::backend::RedisSnapshotBackend::new(
                    Arc::clone(adapter),
                    self.volume_id,
                ),
            ));
        }
        self.self_weak
            .get()
            .and_then(Weak::upgrade)
            .map(|engine| engine as Arc<dyn crate::snapshot_ports::SnapshotPolicyStore>)
    }

    fn apply_regular_file_overlay_batch(
        &self,
        mutations: &[crate::engine::RegularFileOverlayMutation],
    ) -> MetaResult<Vec<Option<InodeAttr>>> {
        self.mutate(|local| local.apply_regular_file_overlay_batch(mutations))
    }

    fn flush_regular_file_overlay_slices_with_attr(
        &self,
        ino: Ino,
        chunk_slices: &[(ChunkId, Vec<crate::schema::SliceRecord>)],
        attr: Option<&InodeAttr>,
    ) -> MetaResult<Option<InodeAttr>> {
        self.mutate(|local| {
            local.flush_regular_file_overlay_slices_with_attr(ino, chunk_slices, attr)
        })
    }
}
