use super::*;

#[test]
fn subtree_lists_ignored_scratch_and_trash_without_descending() {
    let (_tmp, _rt, vfs, _meta) = fixture();
    let scratch = vfs
        .store_scratch_entry(b"scratch", InodeAttr::new_dir(0, ROOT_INO, 0, 0, 0o755))
        .unwrap();
    vfs.store_scratch_entry(b"hidden", InodeAttr::new_file(0, scratch.ino, 0, 0, 0o644))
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
    let result = _rt
        .block_on(vfs.subtree_status(ROOT_INO, None, &CancellationToken::new()))
        .unwrap();
    assert_eq!(result.skipped, 3);
    assert_eq!(result.entries.len(), 4);
    let entries = result.entries;
    for ino in [scratch.ino, ignored.ino, trash.ino] {
        assert!(
            entries
                .iter()
                .any(|entry| entry.ino == ino && entry.status.excluded_from_barrier())
        );
    }
}

#[test]
fn subtree_budget_counts_visible_paths_and_never_follows_symlinks() {
    let (_tmp, rt, vfs, meta) = fixture();
    let file = published(&meta);
    meta.link(file, ROOT_INO, b"alias").unwrap();
    let link = meta.create_symlink(ROOT_INO, b"loop", b".", 0, 0).unwrap();
    let cancel = CancellationToken::new();
    for budget in 0..=4 {
        let result = rt
            .block_on(vfs.subtree_status(ROOT_INO, Some(budget), &cancel))
            .unwrap();
        assert_eq!(result.entries.len(), budget);
        assert_eq!(result.truncated, budget < 4);
        if result.truncated {
            assert_eq!(result.state, PathSyncState::Unknown);
        } else {
            assert_eq!(result.unique_inodes, 3);
            assert!(
                result
                    .entries
                    .iter()
                    .any(|e| e.ino == link.ino && e.kind == FileType::Symlink)
            );
        }
    }
    cancel.cancel();
    assert!(
        rt.block_on(vfs.subtree_status(ROOT_INO, None, &cancel))
            .is_err()
    );
}

#[test]
fn subtree_rename_at_yield_keeps_one_consistent_tree() {
    let (_tmp, rt, vfs, meta) = fixture();
    let dir = meta.create_dir(ROOT_INO, b"dir", 0, 0, 0o755).unwrap();
    let child = meta.create_file(dir.ino, b"old", 0, 0, 0o644).unwrap();
    rt.block_on(async {
        let cancel = CancellationToken::new();
        let walk = vfs.subtree_status(ROOT_INO, None, &cancel);
        tokio::pin!(walk);
        assert!(futures::poll!(&mut walk).is_pending());
        meta.rename(dir.ino, b"old", ROOT_INO, b"new").unwrap();
        let result = tokio::time::timeout(Duration::from_secs(2), walk)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.entries.len(), 3);
        assert!(
            result
                .entries
                .iter()
                .any(|entry| entry.ino == child.ino && entry.name == b"old")
        );
    });
}

#[test]
fn barrier_empty_draft_has_no_publication_proof_at_zero() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = meta
        .create_file(ROOT_INO, b"draft", 0, 0, 0o644)
        .unwrap()
        .ino;
    let row = meta.get_inode_lifecycle(ino).unwrap().unwrap();
    assert_eq!(row.local_content_epoch, 0);
    let token = capture(&rt, &vfs, ino);
    let end = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    let step = step_at(&rt, &vfs, &meta, token, end);
    assert_eq!(step.outcome, BarrierOutcome::Progress);
    assert_eq!(step.remaining_inodes, 1);
    assert_eq!(step.metadata_gap, Some(0));
    assert!(
        meta.publish_regular_file_overlay_to_base_if_matches(ino, 0)
            .unwrap()
    );
    assert_eq!(
        step_at(&rt, &vfs, &meta, token, end).outcome,
        BarrierOutcome::Progress
    );
    assert_eq!(
        step_at(
            &rt,
            &vfs,
            &meta,
            token,
            meta.get_counter(NEXT_EVENT_SEQ).unwrap()
        )
        .outcome,
        BarrierOutcome::Synced
    );
}

#[test]
fn barrier_requires_later_finalize_even_if_initial_cursor_passed() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
    rt.block_on(vfs.write_fh(fh, ino, 0, b"data")).unwrap();
    rt.block_on(vfs.fsync(ino, false)).unwrap();
    let initial = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    let token = capture(&rt, &vfs, ROOT_INO);
    let first = step_at(&rt, &vfs, &meta, token, initial);
    assert_eq!(first.outcome, BarrierOutcome::Progress);
    assert_eq!(first.remaining_bytes, Some(4));
    assert_eq!(first.reasons, [Reason::Uploading]);
    meta.rename(ROOT_INO, b"file", ROOT_INO, b"moved").unwrap();
    let (epoch, ids) = crate::vfs::tests::mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
    let uploaded = step_at(&rt, &vfs, &meta, token, initial);
    assert_eq!(uploaded.reasons, [Reason::PublishingMetadata]);
    crate::vfs::tests::publish_current_file_graph(&meta, ino, epoch, &ids);
    let final_end = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    assert!(final_end > initial);
    use studiofs_meta::engine::PathPublication;
    let confirmed = vfs.evaluate_with_proof(token, ack(&meta, initial), |boundary| {
        assert_eq!(boundary, final_end);
        Ok(PathPublication::Completed)
    });
    assert_eq!(confirmed.outcome, BarrierOutcome::Synced);
    rt.block_on(vfs.write_fh(fh, ino, 0, b"later")).unwrap();
    rt.block_on(vfs.fsync(ino, false)).unwrap();
    meta.create_file(ROOT_INO, b"new", 0, 0, 0o644).unwrap();
    let step = step_at(&rt, &vfs, &meta, token, initial);
    assert_eq!(step.outcome, BarrierOutcome::Progress);
    assert_eq!(step.metadata_gap, Some(final_end - initial));
    assert_eq!(step.reasons, [Reason::MetadataSyncPending]);
    assert_eq!(step.remaining_inodes, 1);
    assert_eq!(
        step_at(&rt, &vfs, &meta, token, final_end - 1).outcome,
        BarrierOutcome::Progress
    );
    assert_eq!(
        step_at(&rt, &vfs, &meta, token, final_end).outcome,
        BarrierOutcome::Synced
    );
}

#[test]
fn barrier_warns_only_for_handles_with_buffered_writes() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
    let _clean = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
    rt.block_on(vfs.write_fh(fh, ino, 0, b"buffer")).unwrap();
    let end = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    let step = step_at(&rt, &vfs, &meta, capture(&rt, &vfs, ino), end);
    assert_eq!(step.unflushed_handles, 1);
    assert_eq!(step.outcome, BarrierOutcome::Synced);
    assert_eq!(vfs.state.writer_stack.dirty_bytes_for_inode(ino), 6);
    assert_eq!(meta.get_counter(NEXT_EVENT_SEQ).unwrap(), end);
}

use tokio::time::Instant as Deadline;

fn capture(rt: &tokio::runtime::Runtime, vfs: &StudioVfs, ino: Ino) -> BarrierToken {
    rt.block_on(vfs.capture_sync_barrier(ino, None, &CancellationToken::new()))
        .unwrap()
}

fn ack(meta: &RedbMetaEngine, cursor: u64) -> Option<studiofs_meta::LocalOutboundAckSnapshot> {
    Some(studiofs_meta::LocalOutboundAckSnapshot {
        local_event_end: meta.get_counter(NEXT_EVENT_SEQ).unwrap(),
        durable_cursor: cursor,
        ..Default::default()
    })
}

fn step_at(
    rt: &tokio::runtime::Runtime,
    vfs: &StudioVfs,
    meta: &RedbMetaEngine,
    token: BarrierToken,
    cursor: u64,
) -> BarrierProgress {
    rt.block_on(vfs.wait_with_ack(token, Deadline::now(), || ack(meta, cursor)))
        .unwrap()
}

#[test]
fn barrier_metadata_rename_waits_only_for_captured_watermark() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = published(&meta);
    meta.rename(ROOT_INO, b"file", ROOT_INO, b"original")
        .unwrap();
    let end = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    let token = capture(&rt, &vfs, ino);
    meta.unlink(ROOT_INO, b"original").unwrap();
    let step = step_at(&rt, &vfs, &meta, token, end - 1);
    assert_eq!(step.metadata_gap, Some(1));
    assert_eq!(step.outcome, BarrierOutcome::Progress);
    assert_eq!(
        step_at(&rt, &vfs, &meta, token, end).outcome,
        BarrierOutcome::Synced
    );
}

#[test]
fn barrier_missing_name_needs_explicit_deletion_without_obligations() {
    let (_tmp, rt, vfs, meta) = fixture();
    let mut attr = meta.create_file(ROOT_INO, b"draft", 0, 0, 0o644).unwrap();
    attr.content_epoch = 1;
    attr.size = 4;
    meta.set_attr(&attr).unwrap();
    let token = capture(&rt, &vfs, attr.ino);
    let end = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    meta.unlink(ROOT_INO, b"draft").unwrap();
    assert_eq!(
        step_at(&rt, &vfs, &meta, token, end).outcome,
        BarrierOutcome::Synced
    );
    let draft = meta
        .create_file(ROOT_INO, b"no-proof", 0, 0, 0o644)
        .unwrap();
    let token = capture(&rt, &vfs, draft.ino);
    meta.unlink(ROOT_INO, b"no-proof").unwrap();
    let step = step_at(
        &rt,
        &vfs,
        &meta,
        token,
        meta.get_counter(NEXT_EVENT_SEQ).unwrap(),
    );
    assert_eq!(step.outcome, BarrierOutcome::Progress);
}

#[test]
fn barrier_local_only_skip_truncation_and_missing_shared_proof() {
    let (_tmp, rt, vfs, meta) = fixture();
    let scratch = vfs
        .store_scratch_entry(b"scratch", InodeAttr::new_file(0, ROOT_INO, 0, 0, 0o644))
        .unwrap();
    let token = capture(&rt, &vfs, scratch.ino);
    let step = rt
        .block_on(vfs.wait_sync_barrier(token, Deadline::now()))
        .unwrap();
    assert_eq!(step.outcome, BarrierOutcome::Progress);
    assert_eq!(step.skipped, 1);
    assert_eq!(step.metadata_gap, None);
    assert_eq!(
        step_at(
            &rt,
            &vfs,
            &meta,
            token,
            meta.get_counter(NEXT_EVENT_SEQ).unwrap()
        )
        .outcome,
        BarrierOutcome::Synced
    );
    let token = rt
        .block_on(vfs.capture_sync_barrier(ROOT_INO, Some(1), &CancellationToken::new()))
        .unwrap();
    let step = rt
        .block_on(vfs.wait_sync_barrier(token, Deadline::now()))
        .unwrap();
    assert_eq!(step.outcome, BarrierOutcome::Truncated);
}

#[test]
fn barrier_sticky_error_wakes_and_survives_recovery_before_resume() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let token = capture(&rt, &vfs, ino);
    rt.block_on(async {
        let wait = vfs.wait_sync_barrier(token, Deadline::now() + Duration::from_secs(30));
        tokio::pin!(wait);
        assert!(futures::poll!(&mut wait).is_pending());
        vfs.mark_upload_sticky_error(ino, &VfsError::WouldBlock);
        vfs.clear_upload_sticky_error(ino);
        let step = tokio::time::timeout(Duration::from_secs(2), wait)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(step.outcome, BarrierOutcome::Error);
    });
}

#[test]
fn barrier_publish_during_check_is_not_missed() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = meta
        .create_file(ROOT_INO, b"file", 0, 0, 0o644)
        .unwrap()
        .ino;
    let token = capture(&rt, &vfs, ino);
    let initial = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    let checks = std::cell::Cell::new(0);
    rt.block_on(async {
        let wait = vfs.wait_with_ack(token, Deadline::now() + Duration::from_secs(30), || {
            checks.set(checks.get() + 1);
            if checks.get() == 1 {
                let stale = ack(&meta, initial);
                assert!(
                    meta.publish_regular_file_overlay_to_base_if_matches(ino, 0)
                        .unwrap()
                );
                stale
            } else {
                ack(&meta, meta.get_counter(NEXT_EVENT_SEQ).unwrap())
            }
        });
        let step = tokio::time::timeout(Duration::from_secs(2), wait)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(step.outcome, BarrierOutcome::Synced);
        assert_eq!(checks.get(), 2);
    });
}

#[test]
fn barrier_deletion_with_deferred_cleanup_is_not_an_exemption() {
    let (_tmp, rt, vfs, meta) = fixture();
    let mut attr = meta.create_file(ROOT_INO, b"payload", 0, 0, 0o644).unwrap();
    attr.content_epoch = 1;
    attr.size = 4;
    meta.set_attr(&attr).unwrap();
    use studiofs_meta::MetaEngine;
    use studiofs_meta::schema::{ChunkId, SliceId, SliceOrder, SliceRange, SliceRecord};
    let record = SliceRecord::new(
        SliceId(1),
        SliceOrder(1),
        SliceRange::new(0, 4).unwrap(),
        PayloadRef::new_partial(8031, 4),
    );
    meta.flush_regular_file_overlay_slices_with_attr(
        attr.ino,
        &[(ChunkId(0), vec![record])],
        Some(&attr),
    )
    .unwrap();
    assert!(
        meta.mark_regular_file_overlay_object_uploaded_if_matches(attr.ino, 1, 8031)
            .unwrap()
    );
    let token = capture(&rt, &vfs, attr.ino);
    meta.unlink(ROOT_INO, b"payload").unwrap();
    let step = step_at(
        &rt,
        &vfs,
        &meta,
        token,
        meta.get_counter(NEXT_EVENT_SEQ).unwrap(),
    );
    assert_eq!(step.outcome, BarrierOutcome::Progress);
    assert_eq!(step.remaining_inodes, 1);
}

#[test]
fn barrier_excludes_writes_after_capture_starts_even_before_walk_reaches_file() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let initial = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    rt.block_on(async {
        let cancel = CancellationToken::new();
        let walk = vfs.capture_sync_barrier(ROOT_INO, None, &cancel);
        tokio::pin!(walk);
        assert!(futures::poll!(&mut walk).is_pending());
        vfs.write(ino, 0, b"new").await.unwrap();
        let token = walk.await.unwrap();
        let step = vfs
            .wait_with_ack(token, Deadline::now(), || ack(&meta, initial))
            .await
            .unwrap();
        assert_eq!(step.outcome, BarrierOutcome::Synced);
    });
}

#[test]
fn subtree_hidden_paths_use_no_budget_and_zero_still_checks_access() {
    let (_tmp, rt, vfs, meta) = fixture();
    let hidden = meta.create_file(ROOT_INO, b"aaa", 0, 0, 0o644).unwrap().ino;
    vfs.set_acl_rule(hidden, "*", AccessLevel::NoAccess)
        .unwrap();
    let visible = meta.create_file(ROOT_INO, b"bbb", 0, 0, 0o644).unwrap().ino;
    let cancel = CancellationToken::new();
    let tree = rt
        .block_on(vfs.subtree_status(ROOT_INO, Some(2), &cancel))
        .unwrap();
    assert!(!tree.truncated);
    assert_eq!(tree.entries[1].ino, visible);
    assert!(
        rt.block_on(vfs.subtree_status(hidden, Some(0), &cancel))
            .is_err()
    );
}

#[test]
fn subtree_skips_cross_platform_trash() {
    let (_tmp, rt, vfs, meta) = fixture();
    for name in [b"$RECYCLE.BIN".as_slice(), b".Trashes", b".Trash-9876"] {
        let dir = meta.create_dir(ROOT_INO, name, 0, 0, 0o755).unwrap();
        meta.create_file(dir.ino, b"child", 0, 0, 0o644).unwrap();
    }
    let tree = rt
        .block_on(vfs.subtree_status(ROOT_INO, None, &CancellationToken::new()))
        .unwrap();
    assert_eq!((tree.skipped, tree.entries.len()), (3, 4));
    let token = capture(&rt, &vfs, ROOT_INO);
    let step = step_at(
        &rt,
        &vfs,
        &meta,
        token,
        meta.get_counter(NEXT_EVENT_SEQ).unwrap(),
    );
    assert_eq!(step.outcome, BarrierOutcome::Synced);
}

#[test]
fn barrier_staged_data_and_buffered_handle_coexist() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
    rt.block_on(vfs.write_fh(fh, ino, 4, b"tail")).unwrap();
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
    let end = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    let step = step_at(&rt, &vfs, &meta, capture(&rt, &vfs, ino), end);
    assert_eq!(step.unflushed_handles, 1);
    assert_eq!(step.outcome, BarrierOutcome::Progress);
}

#[test]
fn barrier_includes_accepted_deferred_metadata() {
    use crate::vfs::namespace::DeferredNamespaceOp;
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let attr = meta.get_attr(ino).unwrap();
    let end = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    vfs.enqueue_deferred_namespace_op(
        None,
        attr.clone(),
        DeferredNamespaceOp::SetAttr {
            attr,
            args: SetattrArgs {
                mode: Some(0o600),
                ..Default::default()
            },
        },
    )
    .unwrap();
    let token = rt.block_on(async {
        let cancel = CancellationToken::new();
        let capture = vfs.capture_sync_barrier(ino, None, &cancel);
        tokio::pin!(capture);
        assert!(futures::poll!(&mut capture).is_pending());
        vfs.drain_deferred_namespace_metadata_for_barrier()
            .await
            .unwrap();
        capture.await.unwrap()
    });
    assert_eq!(
        step_at(&rt, &vfs, &meta, token, end).outcome,
        BarrierOutcome::Progress
    );
    let new_end = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    assert!(new_end > end);
    assert_eq!(
        step_at(&rt, &vfs, &meta, token, new_end).outcome,
        BarrierOutcome::Synced
    );
}

#[test]
fn barrier_wakes_as_each_deletion_obligation_clears() {
    let (_tmp, rt, vfs, meta) = fixture();
    let mut attr = meta
        .create_file(ROOT_INO, b"obligation", 0, 0, 0o644)
        .unwrap();
    attr.content_epoch = 1;
    attr.size = 4;
    meta.set_attr(&attr).unwrap();
    let ino = attr.ino;
    let fh = vfs.open_file(ino, OpenFlags::RDONLY, false).unwrap();
    let token = capture(&rt, &vfs, ino);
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
    vfs.cached_store()
        .submit_upload_with_payload(ino, 0, None, 905, 1, 4);
    meta.unlink(ROOT_INO, b"obligation").unwrap();
    let end = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    let samples = std::cell::Cell::new(0);
    rt.block_on(async {
        let wait = vfs.wait_with_ack(token, Deadline::now() + Duration::from_secs(30), || {
            samples.set(samples.get() + 1);
            ack(&meta, end)
        });
        tokio::pin!(wait);
        assert!(futures::poll!(&mut wait).is_pending());
        vfs.clear_pending_payloads_for_inode(ino);
        assert!(futures::poll!(&mut wait).is_pending());
        assert_eq!(samples.get(), 2);
        vfs.cancel_pending_uploads_for_inode(ino);
        assert!(futures::poll!(&mut wait).is_pending());
        assert_eq!(samples.get(), 3);
        vfs.release_fh(fh).await.unwrap();
        let step = tokio::time::timeout(Duration::from_secs(2), wait)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(step.outcome, BarrierOutcome::Synced);
    });
}

#[test]
fn barrier_deferred_create_can_publish_and_capture_can_be_cancelled() {
    use crate::vfs::namespace::{DeferredNamespaceKey, DeferredNamespaceOp};
    let (_tmp, rt, vfs, meta) = fixture();
    let attr = InodeAttr::new_file(9_000_901, ROOT_INO, 0, 0, 0o644);
    vfs.enqueue_deferred_namespace_op(
        Some(DeferredNamespaceKey::new(ROOT_INO, b"new")),
        attr.clone(),
        DeferredNamespaceOp::CreateFile {
            attr: attr.clone(),
            parent: ROOT_INO,
            name: b"new".to_vec(),
            uid: 0,
            gid: 0,
            mode: 0o644,
        },
    )
    .unwrap();
    let token = rt.block_on(async {
        let cancel = CancellationToken::new();
        let first = vfs.capture_sync_barrier(ROOT_INO, None, &cancel);
        tokio::pin!(first);
        assert!(futures::poll!(&mut first).is_pending());
        cancel.cancel();
        assert!(first.await.is_err());
        let cancel = CancellationToken::new();
        let capture = vfs.capture_sync_barrier(ROOT_INO, None, &cancel);
        tokio::pin!(capture);
        assert!(futures::poll!(&mut capture).is_pending());
        vfs.drain_deferred_namespace_metadata_for_barrier()
            .await
            .unwrap();
        capture.await.unwrap()
    });
    let end = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    assert_eq!(step_at(&rt, &vfs, &meta, token, end).remaining_inodes, 1);
    assert!(
        meta.publish_regular_file_overlay_to_base_if_matches(attr.ino, 0)
            .unwrap()
    );
    assert_eq!(
        step_at(
            &rt,
            &vfs,
            &meta,
            token,
            meta.get_counter(NEXT_EVENT_SEQ).unwrap()
        )
        .outcome,
        BarrierOutcome::Synced
    );
}

#[test]
fn barrier_keeps_a_tracked_file_moved_to_trash_during_capture() {
    let (_tmp, rt, vfs, meta) = fixture();
    let trash = meta.create_dir(ROOT_INO, b".Trashes", 0, 0, 0o755).unwrap();
    let file = meta.create_file(ROOT_INO, b"draft", 0, 0, 0o644).unwrap();
    let initial = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    let token = rt.block_on(async {
        let cancel = CancellationToken::new();
        let capture = vfs.capture_sync_barrier(ROOT_INO, None, &cancel);
        tokio::pin!(capture);
        assert!(futures::poll!(&mut capture).is_pending());
        meta.rename(ROOT_INO, b"draft", trash.ino, b"moved")
            .unwrap();
        capture.await.unwrap()
    });
    assert!(vfs.inode_sync_status(file.ino).excluded_from_barrier());
    let step = step_at(&rt, &vfs, &meta, token, initial);
    assert_eq!(step.outcome, BarrierOutcome::Progress);
    assert_eq!((step.remaining_inodes, step.skipped), (1, 1));
}

#[test]
fn barrier_vfs_open_unlink_waits_for_last_close_and_wakes() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = vfs.create(ROOT_INO, b"open", 0, 0, 0o644).unwrap().ino;
    let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
    rt.block_on(vfs.write_fh(fh, ino, 0, b"local")).unwrap();
    rt.block_on(vfs.fsync(ino, false)).unwrap();
    let token = capture(&rt, &vfs, ino);
    let initial = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    vfs.unlink(ROOT_INO, b"open").unwrap();
    assert_eq!(
        step_at(&rt, &vfs, &meta, token, initial).remaining_inodes,
        1
    );
    rt.block_on(async {
        // Park the release after dropping the handle but before orphan commit.
        // A new waiter must not rely on the earlier handle-count notification.
        let gate = vfs
            .state
            .file_session
            .enter_op(ino, FileSessionOperation::Write)
            .await;
        let release = vfs.release_fh(fh);
        tokio::pin!(release);
        assert!(futures::poll!(&mut release).is_pending());
        assert_eq!(vfs.open_count(ino), 0);
        let wait = vfs.wait_with_ack(token, Deadline::now() + Duration::from_secs(30), || {
            ack(&meta, initial)
        });
        tokio::pin!(wait);
        assert!(futures::poll!(&mut wait).is_pending());
        drop(gate);
        release.await.unwrap();
        assert!(meta.get_inode_lifecycle(ino).unwrap().is_none());
        assert!(!vfs.inode_has_pending_uploads(ino));
        let step = tokio::time::timeout(Duration::from_secs(2), wait)
            .await
            .expect("wake after orphan cleanup")
            .unwrap();
        assert_eq!(step.outcome, BarrierOutcome::Synced);
    });
}

#[test]
fn barrier_vfs_rename_replacing_captured_empty_draft() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = vfs.create(ROOT_INO, b"dst", 0, 0, 0o644).unwrap().ino;
    vfs.create(ROOT_INO, b"src", 0, 0, 0o644).unwrap();
    let token = capture(&rt, &vfs, ino);
    let initial = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    assert_eq!(
        step_at(&rt, &vfs, &meta, token, initial).remaining_inodes,
        1
    );
    vfs.rename(ROOT_INO, b"src", ROOT_INO, b"dst", true)
        .unwrap();
    assert!(meta.get_inode_lifecycle(ino).unwrap().is_none());
    assert_eq!(
        step_at(&rt, &vfs, &meta, token, initial - 1).outcome,
        BarrierOutcome::Progress
    );
    assert_eq!(
        step_at(&rt, &vfs, &meta, token, initial).outcome,
        BarrierOutcome::Synced
    );
}

#[test]
fn subtree_zero_budget_scratch_root_is_truncated_without_mutation() {
    let (_tmp, rt, vfs, meta) = fixture();
    let scratch = vfs
        .store_scratch_entry(b"scratch", InodeAttr::new_dir(0, ROOT_INO, 0, 0, 0o755))
        .unwrap();
    let initial = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    let cancel = CancellationToken::new();
    let tree = rt
        .block_on(vfs.subtree_status(scratch.ino, Some(0), &cancel))
        .unwrap();
    assert!(tree.truncated && tree.entries.is_empty());
    assert_eq!(tree.state, PathSyncState::Unknown);
    let token = rt
        .block_on(vfs.capture_sync_barrier(scratch.ino, Some(0), &cancel))
        .unwrap();
    assert_eq!(
        step_at(&rt, &vfs, &meta, token, initial).outcome,
        BarrierOutcome::Truncated
    );
    assert!(
        rt.block_on(vfs.subtree_status(777, Some(0), &cancel))
            .is_err()
    );
    assert_eq!(meta.get_counter(NEXT_EVENT_SEQ).unwrap(), initial);
}

#[test]
fn barrier_vfs_orphan_removal_cannot_waive_upload_cleanup_or_publication_ack() {
    for publish in [false, true] {
        let (_tmp, rt, vfs, meta) = fixture();
        let ino = vfs.create(ROOT_INO, b"data", 0, 0, 0o644).unwrap().ino;
        let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
        rt.block_on(vfs.write_fh(fh, ino, 0, b"data")).unwrap();
        rt.block_on(vfs.fsync(ino, false)).unwrap();
        let token = capture(&rt, &vfs, ino);
        let (epoch, ids) = crate::vfs::tests::mark_all_overlay_objects_uploaded(&vfs, &meta, ino);
        assert!(!ids.is_empty());
        if publish {
            crate::vfs::tests::publish_current_file_graph(&meta, ino, epoch, &ids);
        }
        let end = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
        vfs.unlink(ROOT_INO, b"data").unwrap();
        rt.block_on(vfs.release_fh(fh)).unwrap();
        if publish {
            assert_eq!(
                step_at(&rt, &vfs, &meta, token, end - 1).outcome,
                BarrierOutcome::Progress
            );
            assert_eq!(
                step_at(&rt, &vfs, &meta, token, end).outcome,
                BarrierOutcome::Synced
            );
        } else {
            let cursor = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
            assert_eq!(step_at(&rt, &vfs, &meta, token, cursor).remaining_inodes, 1);
        }
    }
}

#[test]
fn barrier_vfs_uploaded_orphan_wakes_only_after_last_gc_ack() {
    use studiofs_meta::MetaEngine;
    use studiofs_meta::engine::MetaGc;
    use studiofs_meta::schema::{ChunkId, SliceId, SliceOrder, SliceRange, SliceRecord};

    for replace in [false, true] {
        let (_tmp, rt, vfs, meta) = fixture();
        let mut attr = meta.create_file(ROOT_INO, b"dst", 0, 0, 0o644).unwrap();
        let ino = attr.ino;
        attr.content_epoch = 1;
        attr.size = 8;
        let records = [8031, 8032]
            .into_iter()
            .enumerate()
            .map(|(i, id)| {
                let start = i as u32 * 4;
                SliceRecord::new(
                    SliceId(i as u64 + 1),
                    SliceOrder(i as u64 + 1),
                    SliceRange::new(start, start + 4).unwrap(),
                    PayloadRef::new_partial(id, 4),
                )
            })
            .collect();
        meta.flush_regular_file_overlay_slices_with_attr(
            ino,
            &[(ChunkId(0), records)],
            Some(&attr),
        )
        .unwrap();
        for id in [8031, 8032] {
            assert!(
                meta.mark_regular_file_overlay_object_uploaded_if_matches(ino, 1, id)
                    .unwrap()
            );
        }
        let token = capture(&rt, &vfs, ino);
        let initial = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
        if replace {
            meta.create_file(ROOT_INO, b"src", 0, 0, 0o644).unwrap();
            vfs.rename(ROOT_INO, b"src", ROOT_INO, b"dst", true)
                .unwrap();
        } else {
            let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
            vfs.unlink(ROOT_INO, b"dst").unwrap();
            rt.block_on(vfs.release_fh(fh)).unwrap();
        }
        assert!(meta.get_inode_lifecycle(ino).unwrap().is_none());
        assert_eq!(meta.get_pending_deletions().unwrap().len(), 2);
        assert_eq!(
            step_at(&rt, &vfs, &meta, token, initial).remaining_inodes,
            1
        );
        // Simulate the worker's post-delete commit, without touching remote data.
        meta.remove_pending_deletion(8031).unwrap();
        meta.remove_pending_deletion(8031).unwrap();
        assert_eq!(
            step_at(&rt, &vfs, &meta, token, initial).remaining_inodes,
            1
        );
        rt.block_on(async {
            let wait = vfs.wait_with_ack(token, Deadline::now() + Duration::from_secs(30), || {
                ack(&meta, initial)
            });
            tokio::pin!(wait);
            assert!(futures::poll!(&mut wait).is_pending());
            meta.remove_pending_deletion(8032).unwrap();
            assert!(meta.get_pending_deletions().unwrap().is_empty());
            let step = tokio::time::timeout(Duration::from_secs(2), wait)
                .await
                .expect("wake after the final committed GC acknowledgement")
                .unwrap();
            assert_eq!(step.outcome, BarrierOutcome::Synced);
        });
    }
}

#[test]
fn barrier_quarantine_reports_captured_file_and_bytes() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
    rt.block_on(vfs.write_fh(fh, ino, 0, b"data")).unwrap();
    rt.block_on(vfs.fsync(ino, false)).unwrap();
    let token = capture(&rt, &vfs, ino);
    let step = vfs.evaluate_with_proof(token, ack(&meta, 1), |_| {
        Ok(studiofs_meta::engine::PathPublication::Quarantined)
    });
    assert_eq!(step.reasons, [Reason::ByosQuarantine]);
    assert_eq!(step.remaining_inodes, 1);
    assert_eq!(step.remaining_bytes, Some(4));
}
