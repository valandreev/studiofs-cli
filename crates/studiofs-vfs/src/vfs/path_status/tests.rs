mod subtree_barrier;
mod virtual_xattr;

use super::*;
use crate::vfs::tests::make_unstarted_test_vfs;
use studiofs_meta::RedbMetaEngine;
use studiofs_meta::engine::{MetaFsOps, MetaInodes, MetaPayloadObjects, MetaSymlink, MetaXattr};
use studiofs_meta::schema::{InodeLifecycleState, counters::NEXT_EVENT_SEQ};

fn fixture() -> (
    tempfile::TempDir,
    Arc<tokio::runtime::Runtime>,
    Arc<StudioVfs>,
    Arc<RedbMetaEngine>,
) {
    let tmp = studiofs_test_support::workspace_target_tempdir("inode-status-");
    let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "inode-status");
    (tmp, rt, vfs, meta)
}

fn mirror(meta: &RedbMetaEngine) {
    let events = meta
        .read_events_range(1, meta.get_counter(NEXT_EVENT_SEQ).unwrap())
        .unwrap();
    meta.apply_replica_events_to_base(&events).unwrap();
}

fn published(meta: &RedbMetaEngine) -> Ino {
    let ino = meta
        .create_file(ROOT_INO, b"file", 0, 0, 0o644)
        .unwrap()
        .ino;
    assert!(
        meta.publish_regular_file_overlay_to_base_if_matches(ino, 0)
            .unwrap()
    );
    mirror(meta);
    ino
}

fn reason(status: PathSyncStatus, state: PathSyncState, why: Reason) {
    assert_eq!(
        status,
        PathSyncStatus {
            state,
            detail: Some(PathSyncDetail::Reason(why))
        }
    );
    assert!(!status.excluded_from_barrier());
}

#[test]
fn local_only_empty_draft_is_tracked() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = meta
        .create_file(ROOT_INO, b"draft", 0, 0, 0o644)
        .unwrap()
        .ino;
    reason(
        vfs.inode_sync_status(ino),
        PathSyncState::Local,
        Reason::PendingWrites,
    );
}

#[test]
fn published_requires_live_shared_evidence_and_matching_epochs() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let mut sample = meta.inode_sync_evidence(ino, false).unwrap();
    assert!(!sample.metadata_pending);
    assert_eq!(vfs.inode_sync_status(ino).state, PathSyncState::Unknown);
    sample.shared_generation = Some(1);
    assert_eq!(
        PathSyncStatus::classify(Some(&sample), true).state,
        PathSyncState::Synced
    );
    assert_eq!(
        PathSyncStatus::classify(Some(&sample), false).state,
        PathSyncState::Unknown
    );
    sample.lifecycle.as_mut().unwrap().published_content_epoch = 0;
    assert_ne!(
        PathSyncStatus::classify(Some(&sample), true).state,
        PathSyncState::Synced
    );
    sample.lifecycle = None;
    assert_eq!(
        PathSyncStatus::classify(Some(&sample), true).state,
        PathSyncState::Unknown
    );
}

#[test]
fn deleted_before_publish_is_not_a_live_success() {
    let (_tmp, _rt, _vfs, meta) = fixture();
    let ino = published(&meta);
    let mut attr = meta.get_attr(ino).unwrap();
    attr.content_epoch += 1;
    attr.size = 12;
    meta.set_attr(&attr).unwrap();
    meta.unlink_open_handle(ROOT_INO, b"file").unwrap();
    let mut sample = meta.inode_sync_evidence(ino, false).unwrap();
    assert_eq!(
        sample.lifecycle.as_ref().unwrap().state,
        InodeLifecycleState::DeletedBeforePublish
    );
    sample.shared_generation = Some(1);
    assert_eq!(
        PathSyncStatus::classify(Some(&sample), true).state,
        PathSyncState::Unknown
    );
}

#[test]
fn uploading_and_sticky_error_survive_missing_inputs() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = published(&meta);
    vfs.cached_store().submit_upload(ino, 0, 930, 1);
    reason(
        vfs.inode_sync_status(ino),
        PathSyncState::Local,
        Reason::Uploading,
    );
    vfs.state
        .upload
        .upload_sticky_errors
        .lock()
        .insert(ino, "failed".into());
    vfs.set_pg_sync_lifecycle_for_test(Some(PgSyncLifecycle::Fatal));
    reason(
        vfs.inode_sync_status(ino),
        PathSyncState::Error,
        Reason::SyncFailed,
    );
}

#[test]
fn publish_ready_is_not_shared_acknowledgement() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let mut attr = meta.get_attr(ino).unwrap();
    attr.content_epoch += 1;
    attr.size = 30;
    attr.upload_state = MetaUploadState::Uploading;
    meta.set_attr(&attr).unwrap();
    assert_eq!(
        meta.get_inode_lifecycle(ino).unwrap().unwrap().state,
        InodeLifecycleState::PublishReady
    );
    reason(
        vfs.inode_sync_status(ino),
        PathSyncState::Local,
        Reason::PublishingMetadata,
    );
}

#[test]
fn metadata_only_rename_chmod_symlink_and_xattr() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let check = |ino| {
        reason(
            vfs.inode_sync_status(ino),
            PathSyncState::Local,
            Reason::MetadataSyncPending,
        )
    };
    meta.rename(ROOT_INO, b"file", ROOT_INO, b"renamed")
        .unwrap();
    check(ino);
    mirror(&meta);
    let mut attr = meta.get_attr(ino).unwrap();
    attr.mode = 0o600;
    meta.set_attr(&attr).unwrap();
    check(ino);
    let link = meta
        .create_symlink(ROOT_INO, b"link", b"renamed", 0, 0)
        .unwrap();
    mirror(&meta);
    meta.set_symlink_target(link.ino, b"elsewhere").unwrap();
    check(link.ino);
    meta.set_xattr(ino, b"user.flag", b"value", 0).unwrap();
    check(ino);
    mirror(&meta);
    meta.remove_xattr(ino, b"user.flag").unwrap();
    check(ino);
}

#[test]
fn dirty_attributes_survive_degraded_lifecycle_and_missing_inode_is_unknown() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = published(&meta);
    for lifecycle in [PgSyncLifecycle::Degraded, PgSyncLifecycle::Fatal] {
        vfs.set_pg_sync_lifecycle_for_test(Some(lifecycle));
        reason(
            vfs.inode_sync_status(ino),
            PathSyncState::Unknown,
            Reason::StatusUnavailable,
        );
    }
    vfs.state
        .namespace
        .dirty_attrs
        .lock()
        .insert(ino, meta.get_attr(ino).unwrap());
    reason(
        vfs.inode_sync_status(ino),
        PathSyncState::Local,
        Reason::PendingWrites,
    );
    reason(
        vfs.inode_sync_status(700),
        PathSyncState::Unknown,
        Reason::StatusUnavailable,
    );
}

#[test]
fn scratch_ignored_and_trash_are_excluded() {
    let (_tmp, _rt, vfs, _meta) = fixture();
    let scratch = vfs
        .store_scratch_entry(b"scratch", InodeAttr::new_file(0, ROOT_INO, 0, 0, 0o600))
        .unwrap();
    let ignored = vfs
        .mkdir(ROOT_INO, b".Spotlight-V100", 0, 0, 0o755)
        .unwrap();
    let trash = vfs
        .mkdir(
            ROOT_INO,
            &vfs.native_trash_profile().root_name(),
            0,
            0,
            0o755,
        )
        .unwrap();
    for ino in [scratch.ino, ignored.ino, trash.ino] {
        let status = vfs.inode_sync_status(ino);
        assert!(status.excluded_from_barrier());
        assert_eq!(
            serde_json::to_value(status).unwrap(),
            serde_json::json!({"state":"local","detail":"local-only"})
        );
    }
}

#[test]
fn concurrent_write_does_not_require_file_session() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = published(&meta);
    rt.block_on(async {
        let session = vfs
            .state
            .file_session
            .enter_op(ino, FileSessionOperation::Write)
            .await;
        let mut write = Box::pin(vfs.write(ino, 0, b"data"));
        assert!(futures::poll!(write.as_mut()).is_pending());
        assert_eq!(vfs.file_session_stats().queued_ops, 1);
        let reader = vfs.clone();
        let sample = tokio::time::timeout(
            Duration::from_secs(3),
            tokio::task::spawn_blocking(move || reader.inode_sync_status(ino)),
        )
        .await
        .unwrap()
        .unwrap();
        assert_ne!(sample.state, PathSyncState::Synced);
        drop(session);
        write.await.unwrap();
        reason(
            vfs.inode_sync_status(ino),
            PathSyncState::Local,
            Reason::PendingWrites,
        );
    });
}

#[test]
fn byte_counts_non_regular_and_missing() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let link = meta
        .create_symlink(ROOT_INO, b"s", b"target", 0, 0)
        .unwrap();
    for ino in [ROOT_INO, link.ino] {
        let bytes = vfs.inode_byte_counts(ino);
        assert_eq!(
            (bytes.logical_bytes, bytes.pending_bytes, bytes.cached_bytes),
            (Some(0), Some(0), Some(0))
        );
    }
    let missing = vfs.inode_byte_counts(777);
    assert_eq!(
        (
            missing.logical_bytes,
            missing.pending_bytes,
            missing.cached_bytes
        ),
        (None, None, None)
    );
}

#[test]
fn byte_counts_writer_upload_and_publication() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
    rt.block_on(vfs.write_fh(fh, ino, 3, b"abcd")).unwrap();
    let bytes = vfs.inode_byte_counts(ino);
    assert_eq!(
        (bytes.logical_bytes, bytes.pending_bytes),
        (Some(7), Some(4))
    );
    rt.block_on(vfs.fsync(ino, false)).unwrap();
    let queued = vfs.pending_uploads_snapshot_for_inode(ino);
    assert_eq!(queued.len(), 1);
    assert_eq!(vfs.inode_byte_counts(ino).pending_bytes, Some(4));
    let (epoch, ids) = crate::vfs::tests::mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
    assert_eq!(vfs.inode_byte_counts(ino).pending_bytes, Some(4));
    // Simulate the worker taking its ticket before the local graph flip.
    assert_eq!(vfs.pop_epoch_finalization(), Some((ino, epoch)));
    crate::vfs::tests::publish_current_file_graph(&meta, ino, epoch, &ids);
    reason(
        vfs.inode_sync_status(ino),
        PathSyncState::Local,
        Reason::PublishingMetadata,
    );
    assert_ne!(vfs.inode_byte_counts(ino).pending_bytes, Some(0));
    mirror(&meta);
    // The fixture has no controller. Supply the shared journal generation
    // separately after applying the actual finalized events to the base.
    let mut pending = PendingBytes::default();
    let mut observed = vfs.observe_inode(ino, Some(&mut pending));
    observed.sample.as_mut().unwrap().shared_generation =
        Some(meta.get_counter(NEXT_EVENT_SEQ).unwrap());
    assert_eq!(
        observed.status().state,
        PathSyncState::Synced,
        "{:?}",
        observed.status()
    );
    let counts = vfs.count_inode_bytes(observed, pending);
    assert_eq!(counts.pending_bytes, Some(0));
    assert_eq!(counts.cached_bytes, Some(4));
}

#[test]
fn byte_counts_packed_object_eviction_and_remote_only() {
    use studiofs_meta::MetaEngine;
    use studiofs_meta::schema::{ChunkId, SliceId, SliceOrder, SliceRange, SliceRecord};
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let mut attr = meta.get_attr(ino).unwrap();
    attr.size = 6;
    attr.content_epoch += 1;
    attr.upload_state = MetaUploadState::Uploading;
    let mut records = Vec::new();
    for (i, id) in [801, 802, 801].into_iter().enumerate() {
        let start = i as u32 * 2;
        let mut payload = PayloadRef::new_partial(id, 2);
        payload.offset = start;
        records.push(SliceRecord::new(
            SliceId(i as u64),
            SliceOrder(i as u64),
            SliceRange::new(start, start + 2).unwrap(),
            payload,
        ));
    }
    meta.flush_regular_file_overlay_slices_with_attr(ino, &[(ChunkId(0), records)], Some(&attr))
        .unwrap();
    let backend = vfs.local_payload_backend();
    backend.put(801, b"0123456789", true).unwrap();
    backend.put(802, b"abcd", true).unwrap();
    let bytes = vfs.inode_byte_counts(ino);
    assert_eq!(bytes.logical_bytes, Some(6));
    assert_eq!(bytes.cached_bytes, Some(14));
    assert_eq!(
        serde_json::to_value(bytes).unwrap()["cached_bytes_granularity"],
        "object"
    );
    meta.link(ino, ROOT_INO, b"alias").unwrap();
    let other = meta
        .create_file(ROOT_INO, b"other", 0, 0, 0o644)
        .unwrap()
        .ino;
    let mut second = meta.get_attr(other).unwrap();
    second.size = 2;
    second.content_epoch = 1;
    second.upload_state = MetaUploadState::Uploading;
    let packed = SliceRecord::new(
        SliceId(0),
        SliceOrder(0),
        SliceRange::new(0, 2).unwrap(),
        PayloadRef::new_partial(801, 2),
    );
    meta.flush_regular_file_overlay_slices_with_attr(
        other,
        &[(ChunkId(0), vec![packed])],
        Some(&second),
    )
    .unwrap();
    let before = backend.try_object_stats(801).unwrap();
    let capacity = vfs.prefetch_tx.capacity();
    let result = _rt
        .block_on(vfs.subtree_status(ROOT_INO, None, &CancellationToken::new()))
        .unwrap();
    assert_eq!(result.entries.len(), 4);
    assert_eq!(result.unique_inodes, 3);
    assert_eq!(result.bytes.logical_bytes, Some(8));
    assert_eq!(result.bytes.cached_bytes, Some(24));
    assert_eq!(result.bytes.pending_bytes, Some(24));
    assert_eq!(backend.try_object_stats(801).unwrap(), before);
    assert_eq!(vfs.prefetch_tx.capacity(), capacity);
    assert_eq!(
        vfs.fetch_scheduler
            .metrics
            .s3_fetches
            .load(Ordering::Relaxed),
        0
    );
    backend.remove(802).unwrap();
    assert_eq!(vfs.inode_byte_counts(ino).cached_bytes, Some(10));
    backend.remove(801).unwrap();
    assert_eq!(vfs.inode_byte_counts(ino).cached_bytes, Some(0));
}

#[test]
fn byte_counts_dirty_slice_overlaps_queue_and_unknown_length() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = published(&meta);
    vfs.install_persisted_pending_local_dirty_slice(
        ino,
        local_dirty::PersistedPendingLocalDirtySliceSpec {
            block_index: 0,
            file_offset: 0,
            len: 4,
            seq: 1,
            object_id: 905,
            initial_object_offset: 0,
        },
    );
    vfs.local_payload_backend()
        .put(905, b"abcd", false)
        .unwrap();
    reason(
        vfs.inode_sync_status(ino),
        PathSyncState::Local,
        Reason::PendingWrites,
    );
    assert_eq!(vfs.inode_byte_counts(ino).pending_bytes, Some(4));
    vfs.cached_store()
        .submit_upload_with_payload(ino, 0, None, 905, 1, 4);
    assert_eq!(vfs.inode_byte_counts(ino).pending_bytes, Some(4));
    vfs.cached_store().submit_upload(ino, 4, 906, 1);
    assert_eq!(vfs.inode_byte_counts(ino).pending_bytes, None);
}

#[test]
fn uploading_lifecycle_counts_only_unpublished_payloads_without_queue() {
    use studiofs_meta::MetaEngine;
    use studiofs_meta::schema::{
        ChunkId, PayloadRefState, SliceId, SliceOrder, SliceRange, SliceRecord,
    };
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let mut attr = meta.get_attr(ino).unwrap();
    attr.size = 8;
    attr.content_epoch += 1;
    attr.upload_state = MetaUploadState::Updating;
    let slice = |start, id, state| {
        let mut record = SliceRecord::new(
            SliceId(0),
            SliceOrder(0),
            SliceRange::new(start, start + 4).unwrap(),
            PayloadRef::new_partial(id, 4),
        );
        record.payload_state = state;
        record
    };
    let records = vec![
        slice(0, 901, PayloadRefState::Published),
        slice(4, 902, PayloadRefState::Uploading),
    ];
    meta.flush_regular_file_overlay_slices_with_attr(ino, &[(ChunkId(0), records)], Some(&attr))
        .unwrap();
    vfs.local_payload_backend().put(901, b"base", true).unwrap();
    vfs.local_payload_backend()
        .put(902, b"next", false)
        .unwrap();
    reason(
        vfs.inode_sync_status(ino),
        PathSyncState::Local,
        Reason::Uploading,
    );
    let bytes = vfs.inode_byte_counts(ino);
    assert_eq!(bytes.cached_bytes, Some(8));
    assert_eq!(bytes.pending_bytes, Some(4));
}

#[test]
fn metadata_only_pending_has_zero_payload_and_no_unrelated_work() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let mut attr = meta.get_attr(ino).unwrap();
    attr.mode = 0o600;
    meta.set_attr(&attr).unwrap();
    vfs.cached_store()
        .submit_upload_with_payload(ino + 100, 0, None, 824, 1, 10);
    let status = vfs.inode_sync_status(ino);
    assert_eq!(
        serde_json::to_value(status).unwrap(),
        serde_json::json!({"state":"local","detail":"metadata_sync_pending"})
    );
    assert_eq!(vfs.inode_byte_counts(ino).pending_bytes, Some(0));
}

#[test]
fn dirty_attr_cannot_certify_zero_during_payload_handoff() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let mut attr = meta.get_attr(ino).unwrap();
    attr.content_epoch += 1;
    attr.size = 200;
    attr.upload_state = MetaUploadState::Updating;
    vfs.state.namespace.dirty_attrs.lock().insert(ino, attr);
    let bytes = vfs.inode_byte_counts(ino);
    assert_eq!(bytes.logical_bytes, Some(200));
    assert_eq!(bytes.pending_bytes, None);
}

#[test]
fn degraded_local_commit_cannot_confirm_a_clean_shared_inode() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let status = || shared_status(&vfs, ino);
    assert_eq!(status().state, PathSyncState::Synced);
    for lifecycle in [PgSyncLifecycle::Degraded, PgSyncLifecycle::Fatal] {
        vfs.set_pg_sync_lifecycle_for_test(Some(lifecycle));
        assert_eq!(status().state, PathSyncState::Unknown);
    }
    vfs.set_pg_sync_lifecycle_for_test(None);
    vfs.state
        .local_dirty
        .mark_overlay_metadata_error("test failure".into());
    assert_eq!(status().state, PathSyncState::Unknown);
}

#[test]
fn dentry_and_xattr_changes_are_pending_with_matching_attributes() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let check = || {
        meta.apply_replica_events_to_base(&[studiofs_meta::MetaEvent::SetAttr {
            attr: meta.get_attr(ino).unwrap(),
        }])
        .unwrap();
        assert!(!meta.local_overlay_attr_inodes().unwrap().contains(&ino));
        reason(
            vfs.inode_sync_status(ino),
            PathSyncState::Local,
            Reason::MetadataSyncPending,
        );
    };
    meta.rename(ROOT_INO, b"file", ROOT_INO, b"moved").unwrap();
    check();
    mirror(&meta);
    meta.set_xattr(ino, b"user.tag", b"x", 0).unwrap();
    check();
    mirror(&meta);
    meta.remove_xattr(ino, b"user.tag").unwrap();
    check();
}

#[test]
fn byte_counts_ignore_shadowed_base_objects_and_sparse_holes() {
    use studiofs_meta::MetaEngine;
    use studiofs_meta::schema::{ChunkId, SliceId, SliceOrder, SliceRange, SliceRecord};
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let mut attr = meta.get_attr(ino).unwrap();
    attr.content_epoch += 1;
    attr.size = 1 << 40;
    attr.upload_state = MetaUploadState::Updating;
    let slice = |start, id| {
        SliceRecord::new(
            SliceId(0),
            SliceOrder(0),
            SliceRange::new(start, start + 2).unwrap(),
            PayloadRef::new_partial(id, 2),
        )
    };
    meta.flush_regular_file_overlay_slices_with_attr(
        ino,
        &[(ChunkId(0), vec![slice(0, 801), slice(2, 802)])],
        Some(&attr),
    )
    .unwrap();
    let backend = vfs.local_payload_backend();
    backend.put(801, b"xx", false).unwrap();
    backend.put(802, b"yy", false).unwrap();
    let (epoch, ids) = crate::vfs::tests::mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
    crate::vfs::tests::publish_current_file_graph(&meta, ino, epoch, &ids);
    mirror(&meta);
    let mut attr = meta.get_attr(ino).unwrap();
    attr.content_epoch += 1;
    attr.upload_state = MetaUploadState::Updating;
    meta.flush_regular_file_overlay_slices_with_attr(
        ino,
        &[(ChunkId(0), vec![slice(0, 803)])],
        Some(&attr),
    )
    .unwrap();
    backend.put(803, b"packed", false).unwrap();
    let counts = vfs.inode_byte_counts(ino);
    assert_eq!(counts.logical_bytes, Some(1 << 40));
    assert_eq!(counts.cached_bytes, Some(8));
    assert_eq!(counts.pending_bytes, Some(6));
}

fn shared_status(vfs: &StudioVfs, ino: Ino) -> PathSyncStatus {
    let mut observation = vfs.observe_inode(ino, None);
    observation.sample.as_mut().unwrap().shared_generation = Some(1);
    observation.status()
}

#[test]
fn acl_rule_change_is_pending_until_mirrored() {
    use studiofs_meta::engine::MetaAcl;
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = published(&meta);
    meta.set_acl_rule(ino, "editor", AccessLevel::ReadOnly)
        .unwrap();
    reason(
        shared_status(&vfs, ino),
        PathSyncState::Local,
        Reason::MetadataSyncPending,
    );
    mirror(&meta);
    assert_eq!(shared_status(&vfs, ino).state, PathSyncState::Synced);
    meta.set_acl_rule(ino, "editor", AccessLevel::ReadWrite)
        .unwrap();
    reason(
        shared_status(&vfs, ino),
        PathSyncState::Local,
        Reason::MetadataSyncPending,
    );
}

#[test]
fn acl_tombstone_only_affects_its_inode() {
    use studiofs_meta::engine::MetaAcl;
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = published(&meta);
    meta.set_acl_rule(ino, "editor", AccessLevel::ReadOnly)
        .unwrap();
    mirror(&meta);
    meta.remove_acl_rule(ino, "editor").unwrap();
    reason(
        shared_status(&vfs, ino),
        PathSyncState::Local,
        Reason::MetadataSyncPending,
    );
    assert!(
        !meta
            .inode_sync_evidence(ROOT_INO, false)
            .unwrap()
            .metadata_pending
    );
}

#[test]
fn probable_trash_roots_and_descendants_are_excluded_without_creation() {
    use studiofs_meta::engine::MetaNamespace;
    let (_tmp, _rt, vfs, meta) = fixture();
    let native = vfs.native_trash_profile().root_name();
    let root = meta
        .create_dir(ROOT_INO, b".Trash-12345", 0, 0, 0o700)
        .unwrap();
    let dir = meta.create_dir(root.ino, b"files", 0, 0, 0o700).unwrap();
    let file = meta.create_file(dir.ino, b"removed", 0, 0, 0o600).unwrap();
    let before = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    for ino in [root.ino, dir.ino, file.ino] {
        assert!(vfs.inode_sync_status(ino).excluded_from_barrier(), "{ino}");
    }
    assert_eq!(meta.get_counter(NEXT_EVENT_SEQ).unwrap(), before);
    assert!(matches!(
        meta.lookup(ROOT_INO, &native),
        Err(MetaError::EntryNotFound { .. })
    ));
    meta.link(file.ino, ROOT_INO, b"live").unwrap();
    assert!(!vfs.inode_sync_status(file.ino).excluded_from_barrier());
}

#[test]
fn unresolved_directory_ancestry_cannot_confirm_sync_or_exclusion() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let mut dir = meta.create_dir(ROOT_INO, b"plain", 0, 0, 0o700).unwrap();
    dir.parent = 4567;
    meta.set_attr(&dir).unwrap();
    mirror(&meta);
    reason(
        shared_status(&vfs, dir.ino),
        PathSyncState::Unknown,
        Reason::StatusUnavailable,
    );
}

#[test]
fn empty_persisted_draft_cannot_certify_zero_for_growing_dirty_file() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let mut attr = meta.create_file(ROOT_INO, b"new", 0, 0, 0o600).unwrap();
    let ino = attr.ino;
    assert!(attr.is_unpublished_empty_draft());
    assert_eq!(vfs.inode_byte_counts(ino).pending_bytes, Some(0));
    attr.size = 200;
    vfs.state.namespace.dirty_attrs.lock().insert(ino, attr);
    let bytes = vfs.inode_byte_counts(ino);
    assert_eq!(bytes.logical_bytes, Some(200));
    assert_eq!(bytes.pending_bytes, None);
}

#[test]
fn detached_writer_cannot_report_only_an_unrelated_queued_object() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
    rt.block_on(vfs.write_fh(fh, ino, 4, b"more")).unwrap();
    let stack = &vfs.state.writer_stack;
    assert_eq!(stack.prepare_finish_inode(ino).unwrap(), 1);
    let finished = stack.finish_prepared_inode(ino, 906, false).unwrap();
    assert_eq!(finished.len(), 1);
    assert!(stack.has_unsettled_writers(ino));
    assert_eq!(stack.dirty_bytes_for_inode(ino), 0);
    vfs.cached_store()
        .submit_upload_with_payload(ino, 0, None, 905, 1, 4);
    assert_eq!(vfs.inode_byte_counts(ino).pending_bytes, None);
}

#[test]
fn equal_writer_byte_count_after_drain_cannot_validate_an_old_sample() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
    rt.block_on(vfs.write_fh(fh, ino, 0, b"abcd")).unwrap();
    let mut pending = PendingBytes::default();
    let observed = vfs.observe_inode(ino, Some(&mut pending));
    assert_eq!(
        rt.block_on(vfs.materialize_writer_stack_for_inode(ino))
            .unwrap(),
        4
    );
    rt.block_on(vfs.write_fh(fh, ino, 4, b"efgh")).unwrap();
    assert_eq!(vfs.state.writer_stack.dirty_bytes_for_inode(ino), 4);
    assert_eq!(vfs.count_inode_bytes(observed, pending).pending_bytes, None);
    assert_eq!(vfs.inode_byte_counts(ino).pending_bytes, Some(8));
}

#[test]
fn unrelated_writer_does_not_invalidate_pending_bytes() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let other = meta
        .create_file(ROOT_INO, b"other", 0, 0, 0o600)
        .unwrap()
        .ino;
    let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
    let other_fh = vfs.open_file(other, OpenFlags::RDWR, false).unwrap();
    rt.block_on(vfs.write_fh(fh, ino, 0, b"abcd")).unwrap();
    let mut pending = PendingBytes::default();
    let observed = vfs.observe_inode(ino, Some(&mut pending));
    rt.block_on(vfs.write_fh(other_fh, other, 0, b"elsewhere"))
        .unwrap();
    assert_eq!(
        vfs.count_inode_bytes(observed, pending).pending_bytes,
        Some(4)
    );
}

#[test]
fn queued_bytes_cannot_hide_a_write_drained_during_observation() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
    vfs.cached_store()
        .submit_upload_with_payload(ino, 0, None, 905, 1, 4);
    let mut pending = PendingBytes::default();
    let observed = vfs.observe_inode(ino, Some(&mut pending));
    rt.block_on(vfs.write_fh(fh, ino, 4, b"more")).unwrap();
    assert_eq!(
        rt.block_on(vfs.materialize_writer_stack_for_inode(ino))
            .unwrap(),
        4
    );
    assert_eq!(vfs.state.writer_stack.dirty_bytes_for_inode(ino), 0);
    assert_eq!(vfs.count_inode_bytes(observed, pending).pending_bytes, None);
    assert_eq!(vfs.inode_byte_counts(ino).pending_bytes, Some(8));
}

#[test]
fn find_sync_state_tracks_live_evidence_and_sticky_failure_per_observation() {
    use crate::find::{FindFilters, SyncMatch};
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let select = |state| {
        FindFilters {
            sync_states: vec![state],
            ..Default::default()
        }
        .compile()
        .unwrap()
    };
    let synced = select(PathSyncState::Synced);
    assert_eq!(
        synced.select_sync(|| vfs.inode_sync_status(ino)),
        SyncMatch::Rejected
    );
    // Only the synthetic shared-generation evidence distinguishes this from
    // the unconfirmed local redb publication above.
    assert_eq!(
        synced.select_sync(|| shared_status(&vfs, ino)),
        SyncMatch::Selected(PathSyncStatus {
            state: PathSyncState::Synced,
            detail: None
        })
    );
    vfs.set_pg_sync_lifecycle_for_test(Some(PgSyncLifecycle::Fatal));
    assert_eq!(
        synced.select_sync(|| shared_status(&vfs, ino)),
        SyncMatch::Rejected
    );
    vfs.state
        .upload
        .upload_sticky_errors
        .lock()
        .insert(ino, "fixture".into());
    assert_eq!(
        select(PathSyncState::Error).select_sync(|| vfs.inode_sync_status(ino)),
        SyncMatch::Selected(PathSyncStatus::reason(
            PathSyncState::Error,
            Reason::SyncFailed
        ))
    );
    assert_eq!(
        synced.select_sync(|| shared_status(&vfs, ino)),
        SyncMatch::Rejected
    );
}
