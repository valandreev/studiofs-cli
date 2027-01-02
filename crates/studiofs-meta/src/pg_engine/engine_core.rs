//! Owns trait delegation from public metadata traits into PG engine internals.

use super::PgMetaEngine;
use crate::engine::{MetaEngineCore, MetaError, MetaResult, MetadataWriteObservability};
use crate::types::*;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

impl MetaEngineCore for PgMetaEngine {
    fn tier_policy_store(&self) -> Option<&dyn crate::tier::TierPolicyStore> {
        Some(self)
    }
    fn attachment_store(&self) -> Option<&dyn crate::attachments::AttachmentStore> {
        Some(self)
    }
    fn create_scratch_entry(&self, parent: Ino, name: &[u8], attr: &InodeAttr) -> MetaResult<()> {
        self.local.create_scratch_entry(parent, name, attr)
    }

    fn create_scratch_symlink(
        &self,
        parent: Ino,
        name: &[u8],
        target: &[u8],
        attr: &InodeAttr,
    ) -> MetaResult<()> {
        self.local
            .create_scratch_symlink(parent, name, target, attr)
    }

    fn lookup_scratch_entry(&self, parent: Ino, name: &[u8]) -> MetaResult<Option<Ino>> {
        self.local.lookup_scratch_entry(parent, name)
    }

    fn readdir_scratch(&self, parent: Ino) -> MetaResult<Vec<(Vec<u8>, InodeAttr)>> {
        self.local.readdir_scratch(parent)
    }

    fn has_scratch_children(&self, parent: Ino) -> MetaResult<bool> {
        self.local.has_scratch_children(parent)
    }

    fn get_scratch_attr(&self, ino: Ino) -> MetaResult<InodeAttr> {
        self.local.get_scratch_attr(ino)
    }

    fn set_scratch_attr(&self, attr: &InodeAttr) -> MetaResult<()> {
        self.local.set_scratch_attr(attr)
    }

    fn truncate_scratch(&self, ino: Ino, new_size: u64, attr: &InodeAttr) -> MetaResult<Vec<u64>> {
        self.local.truncate_scratch(ino, new_size, attr)
    }

    fn commit_scratch_overlay_with_times(
        &self,
        ino: Ino,
        chunks: &[(crate::schema::ChunkId, Vec<crate::schema::SliceRecord>)],
        times: Option<(i64, i64)>,
    ) -> MetaResult<Vec<u64>> {
        self.local
            .commit_scratch_overlay_with_times(ino, chunks, times)
    }

    fn get_scratch_overlay(
        &self,
        ino: Ino,
        chunk: crate::schema::ChunkId,
    ) -> MetaResult<Option<crate::schema::RegularFileChunkState>> {
        self.local.get_scratch_overlay(ino, chunk)
    }

    fn lookup_scratch_slices(
        &self,
        ino: Ino,
        offset: u64,
        length: u64,
    ) -> MetaResult<Vec<ResolvedSliceSpan>> {
        self.local.lookup_scratch_slices(ino, offset, length)
    }

    fn get_scratch_symlink_target(&self, ino: Ino) -> MetaResult<Vec<u8>> {
        self.local.get_scratch_symlink_target(ino)
    }

    fn unlink_scratch_entry(
        &self,
        parent: Ino,
        name: &[u8],
        keep_open_inode: bool,
    ) -> MetaResult<(InodeAttr, Vec<u64>)> {
        self.local
            .unlink_scratch_entry(parent, name, keep_open_inode)
    }

    fn clean_scratch_entry(
        &self,
        parent: Ino,
        name: &[u8],
        expected_ino: Ino,
        kind: FileType,
        mtime_cutoff: Option<i64>,
    ) -> MetaResult<(InodeAttr, Vec<u64>)> {
        self.local
            .clean_scratch_entry(parent, name, expected_ino, kind, mtime_cutoff)
    }

    fn finalize_orphan_scratch_inode(&self, ino: Ino) -> MetaResult<Vec<u64>> {
        self.local.finalize_orphan_scratch_inode(ino)
    }

    fn rmdir_scratch_entry(&self, parent: Ino, name: &[u8]) -> MetaResult<InodeAttr> {
        self.local.rmdir_scratch_entry(parent, name)
    }

    fn rename_scratch_entry(
        &self,
        parent: Ino,
        name: &[u8],
        new_parent: Ino,
        new_name: &[u8],
        replace_if_exists: bool,
        keep_displaced_open: bool,
    ) -> MetaResult<crate::engine::ScratchRenameResult> {
        self.local.rename_scratch_entry(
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
        self.mutate(|local| local.demote_scratch_entry(source, target, plan))
    }

    fn promote_scratch_entry(
        &self,
        source: (Ino, &[u8]),
        target: (Ino, &[u8]),
        ino: Ino,
        frozen: &std::collections::HashSet<Ino>,
        replace: bool,
    ) -> MetaResult<(crate::RenameAtomicResult, Vec<InodeAttr>)> {
        self.mutate(|local| local.promote_scratch_entry(source, target, ino, frozen, replace))
    }

    fn list_tracked_parent_scratch_entries(&self) -> MetaResult<Vec<(Ino, Vec<u8>, InodeAttr)>> {
        self.local.list_tracked_parent_scratch_entries()
    }

    fn scratch_replay_merge_generation(&self) -> u64 {
        self.local.scratch_replay_merge_generation()
    }

    fn promote_scratch_in_place(
        &self,
        parent: Ino,
        name: &[u8],
        ino: Ino,
        frozen: &std::collections::HashSet<Ino>,
        kept_scratch: &std::collections::HashSet<Ino>,
        conflict_client: Option<&str>,
    ) -> MetaResult<crate::engine::ScratchAutoPromoteResult> {
        self.mutate(|local| {
            local.promote_scratch_in_place(parent, name, ino, frozen, kept_scratch, conflict_client)
        })
    }

    fn set_scratch_xattr(&self, ino: Ino, name: &[u8], value: &[u8]) -> MetaResult<()> {
        self.local.set_scratch_xattr(ino, name, value)
    }

    fn set_scratch_xattr_with_flags(
        &self,
        ino: Ino,
        name: &[u8],
        value: &[u8],
        flags: u32,
    ) -> MetaResult<()> {
        self.local
            .set_scratch_xattr_with_flags(ino, name, value, flags)
    }

    fn get_scratch_xattr(&self, ino: Ino, name: &[u8]) -> MetaResult<Option<Vec<u8>>> {
        self.local.get_scratch_xattr(ino, name)
    }

    fn remove_scratch_xattr(&self, ino: Ino, name: &[u8]) -> MetaResult<()> {
        self.local.remove_scratch_xattr(ino, name)
    }

    fn list_scratch_xattrs(&self, ino: Ino) -> MetaResult<Vec<Vec<u8>>> {
        self.local.list_scratch_xattrs(ino)
    }

    fn list_scratch_conflicts(&self) -> MetaResult<Vec<crate::engine::ScratchConflictRecord>> {
        self.local.list_scratch_conflicts()
    }

    fn clear_scratch_conflict(&self, ino: Ino) -> MetaResult<bool> {
        self.local.clear_scratch_conflict(ino)
    }

    fn list_scratch_orphans(&self) -> MetaResult<Vec<crate::engine::ScratchOrphanRecord>> {
        self.local.list_scratch_orphans()
    }

    fn restore_scratch_orphan(
        &self,
        timestamp_unix_ms: u64,
        root_old_path: &[u8],
        target_parent: Option<Ino>,
        target_name: Option<&[u8]>,
    ) -> MetaResult<InodeAttr> {
        self.local.restore_scratch_orphan_entry(
            Some(self),
            timestamp_unix_ms,
            root_old_path,
            target_parent,
            target_name,
        )
    }

    fn record_payload_root(&self, root: &str) -> MetaResult<()> {
        self.local.record_payload_root(root)
    }

    fn set_scratch_cache_dir(&self, cache_dir: std::path::PathBuf) -> MetaResult<()> {
        self.local.set_scratch_cache_dir(cache_dir)
    }

    fn scratch_orphans_dir(&self) -> MetaResult<std::path::PathBuf> {
        self.local.scratch_orphans_dir()
    }

    fn inspect_scratch_consistency(&self) -> MetaResult<crate::engine::ScratchConsistencyReport> {
        self.local.inspect_scratch_consistency()
    }

    fn repair_scratch_consistency(
        &self,
    ) -> MetaResult<crate::engine::ScratchConsistencyRepairSummary> {
        self.local.repair_scratch_consistency()
    }

    fn load_ignore_rules_cache(&self) -> MetaResult<Option<Vec<u8>>> {
        self.local.load_ignore_rules_cache()
    }

    fn store_ignore_rules_cache(&self, snapshot: &[u8]) -> MetaResult<()> {
        self.local.store_ignore_rules_cache(snapshot)
    }

    fn metadata_write_observability(&self) -> MetadataWriteObservability {
        self.local.metadata_write_observability()
    }

    fn try_acquire_global_janitor_lock(&self) -> MetaResult<bool> {
        // The publication/replay gate (layout, library checksum, volume identity):
        // a deferred start must not clean up a volume that sync refuses.
        self.ensure_remote_format_validated()?;
        {
            let _replication = self
                .replication_lock
                .lock()
                .map_err(|_| MetaError::Storage("pg replication lock poisoned".to_owned()))?;
            self.retire_abandoned_uploads_or_warn();
        }
        let acquired = self.try_acquire_pg_janitor_lock()?;
        #[cfg(feature = "redis")]
        if acquired && self.backend.redis_adapter().is_some() {
            // Redis retirement is fenced by the janitor lease acquired just above.
            let _replication = self
                .replication_lock
                .lock()
                .map_err(|_| MetaError::Storage("pg replication lock poisoned".to_owned()))?;
            self.retire_abandoned_uploads_or_warn();
        }
        Ok(acquired)
    }

    fn release_global_janitor_lock(&self) -> MetaResult<()> {
        self.release_pg_janitor_lock()
    }

    fn get_global_snapshot_pins(&self) -> MetaResult<HashSet<u64>> {
        self.load_pg_global_snapshot_pins()
    }

    fn acquire_file_lock_lease(
        &self,
        ino: Ino,
        kind: HardLockKind,
        lease_ttl: Duration,
    ) -> MetaResult<FileLockLeaseAcquireOutcome> {
        self.ensure_remote_format_validated()?;
        self.ensure_lock_workers_started()?;
        let adapter = self.shared_adapter();
        let coordinator = Arc::clone(&self.file_lock_coordinator);
        let volume_id = self.volume_id;
        let client_id = self.current_client_id()?;
        let command_timeout = self.port_deadline_budget();
        self.run_async(async move {
            let ctx = crate::shared_metadata::RemoteCallContext::with_timeout(
                command_timeout,
                tokio_util::sync::CancellationToken::new(),
            );
            coordinator
                .acquire(
                    adapter.as_ref(),
                    volume_id,
                    ino,
                    &client_id,
                    kind,
                    lease_ttl,
                    &ctx,
                )
                .await
                .map_err(crate::shared_metadata::SharedMetadataError::into_meta_error)
        })
    }

    fn release_file_lock_lease(&self, ino: Ino) -> MetaResult<FileLockLeaseReleaseOutcome> {
        let coordinator = Arc::clone(&self.file_lock_coordinator);
        // Validation can fail and run_async can cancel before polling release.
        coordinator.held().forget(ino);
        self.ensure_remote_format_validated()?;
        let client_id = self.current_client_id()?;
        let adapter = self.shared_adapter();
        let volume_id = self.volume_id;
        let command_timeout = self.port_deadline_budget();
        self.run_async(async move {
            let ctx = crate::shared_metadata::RemoteCallContext::with_timeout(
                command_timeout,
                tokio_util::sync::CancellationToken::new(),
            );
            coordinator
                .release(adapter.as_ref(), volume_id, ino, &client_id, &ctx)
                .await
                .map_err(crate::shared_metadata::SharedMetadataError::into_meta_error)
        })
    }

    fn renew_file_lock_lease(
        &self,
        ino: Ino,
        lease_ttl: Duration,
    ) -> MetaResult<FileLockLeaseRenewOutcome> {
        self.ensure_remote_format_validated()?;
        self.ensure_lock_workers_started()?;
        let adapter = self.shared_adapter();
        let coordinator = Arc::clone(&self.file_lock_coordinator);
        let volume_id = self.volume_id;
        let client_id = self.current_client_id()?;
        let command_timeout = self.port_deadline_budget();
        self.run_async(async move {
            let ctx = crate::shared_metadata::RemoteCallContext::with_timeout(
                command_timeout,
                tokio_util::sync::CancellationToken::new(),
            );
            coordinator
                .renew(
                    adapter.as_ref(),
                    volume_id,
                    ino,
                    &client_id,
                    lease_ttl,
                    &ctx,
                )
                .await
                .map_err(crate::shared_metadata::SharedMetadataError::into_meta_error)
        })
    }

    fn current_file_lock_lease(&self, ino: Ino) -> MetaResult<Option<FileLockLease>> {
        self.ensure_remote_format_validated()?;
        let adapter = self.shared_adapter();
        let coordinator = Arc::clone(&self.file_lock_coordinator);
        let volume_id = self.volume_id;
        let command_timeout = self.port_deadline_budget();
        self.run_async(async move {
            let ctx = crate::shared_metadata::RemoteCallContext::with_timeout(
                command_timeout,
                tokio_util::sync::CancellationToken::new(),
            );
            coordinator
                .refresh_inode(adapter.as_ref(), volume_id, ino, &ctx)
                .await
                .map_err(crate::shared_metadata::SharedMetadataError::into_meta_error)
        })
    }

    fn ensure_known_file_lock_monitoring(&self) -> MetaResult<()> {
        self.ensure_lock_notify_listener_started()
    }

    fn known_file_lock_lease(&self, ino: Ino) -> Option<FileLockLease> {
        self.file_lock_coordinator
            .cache()
            .get_live(ino, Self::now_millis())
    }
}
