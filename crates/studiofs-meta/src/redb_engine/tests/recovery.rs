#[test]
fn test_recover_pending_create_intent_removes_dangling_dentry() {
    let engine = temp_engine();
    let ino = engine.next_inode().unwrap();
    let intent = PendingCreateRecord {
        ino,
        parent: ROOT_INO,
        name: b"ghost-create.txt".to_vec(),
        kind: FileType::RegularFile,
        created_at: 0,
    };
    engine.add_pending_create(&intent).unwrap();
    engine
        .add_entry(
            ROOT_INO,
            b"ghost-create.txt",
            &DirEntryValue {
                ino,
                kind: FileType::RegularFile,
            },
        )
        .unwrap();

    assert!(engine.lookup(ROOT_INO, b"ghost-create.txt").is_ok());
    assert!(engine.get_attr(ino).is_err());

    engine.recover_pending_create_intents().unwrap();

    assert!(engine.lookup(ROOT_INO, b"ghost-create.txt").is_err());
    assert!(engine.list_pending_creates().unwrap().is_empty());
}

#[test]
fn recover_undo_logs_keeps_linked_inode_with_legacy_deferred_delete() {
    // Earlier builds recorded a deferred delete when one name of a hard-linked
    // file was unlinked while open.
    let engine = temp_engine();
    let attr = engine
        .create_file(ROOT_INO, b"legacy-open-link.txt", 1000, 1000, 0o644)
        .unwrap();
    engine
        .link(attr.ino, ROOT_INO, b"legacy-open-link-alias")
        .unwrap();
    engine
        .unlink_open_handle(ROOT_INO, b"legacy-open-link.txt")
        .unwrap();
    engine
        .add_deferred_delete(&DeferredDeleteRecord {
            ino: attr.ino,
            parent: ROOT_INO,
            name: b"legacy-open-link.txt".to_vec(),
            created_at: 0,
        })
        .unwrap();
    engine
        .append_undo_log(&UndoLogRecord {
            op_id: u64::MAX,
            kind: UndoLogKind::DeferredDelete,
            phase: UndoLogPhase::Started,
            ino: attr.ino,
            parent: ROOT_INO,
            name: b"legacy-open-link.txt".to_vec(),
            created_at: 0,
        })
        .unwrap();

    engine.recover_undo_logs().unwrap();

    assert_eq!(engine.get_attr(attr.ino).unwrap().nlink, 1);
    assert_eq!(
        engine
            .lookup(ROOT_INO, b"legacy-open-link-alias")
            .unwrap()
            .ino,
        attr.ino
    );
    assert!(
        !engine
            .list_deferred_deletes()
            .unwrap()
            .iter()
            .any(|record| record.ino == attr.ino)
    );
}

#[test]
fn test_recover_undo_logs_replays_deferred_delete() {
    let engine = temp_engine();
    let parent = ROOT_INO;
    let name = b"orphaned-open-unlink.txt";

    let attr = engine.create_file(parent, name, 1000, 1000, 0o644).unwrap();
    let unlinked = engine.unlink_open_handle(parent, name).unwrap();
    assert_eq!(unlinked.ino, attr.ino);

    let deferred_before = engine.list_deferred_deletes().unwrap();
    assert!(deferred_before.iter().any(|r| r.ino == attr.ino));
    let undo_before = engine.list_undo_logs().unwrap();
    assert!(
        undo_before
            .iter()
            .any(|r| r.kind == UndoLogKind::DeferredDelete && r.ino == attr.ino)
    );
    assert!(engine.get_attr(attr.ino).is_ok());

    let touched = engine.recover_undo_logs().unwrap();
    assert!(touched.contains(&parent));

    assert!(matches!(
        engine.get_attr(attr.ino),
        Err(MetaError::InodeNotFound(_))
    ));
    let deferred_after = engine.list_deferred_deletes().unwrap();
    assert!(!deferred_after.iter().any(|r| r.ino == attr.ino));
    let undo_after = engine.list_undo_logs().unwrap();
    assert!(
        !undo_after
            .iter()
            .any(|r| r.kind == UndoLogKind::DeferredDelete && r.ino == attr.ino)
    );
}

#[test]
fn test_recover_undo_logs_replays_deferred_delete_with_fragmented_graph() {
    let engine = temp_engine();
    let parent = ROOT_INO;
    let name = b"orphaned-fragmented-open-unlink.txt";

    let attr = engine.create_file(parent, name, 1000, 1000, 0o644).unwrap();
    let mut file_attr = engine.get_attr(attr.ino).unwrap();
    file_attr.size = DEFAULT_BLOCK_SIZE as u64;
    file_attr.content_epoch = 1;
    engine.set_attr(&file_attr).unwrap();

    let midpoint = DEFAULT_BLOCK_SIZE / 2;
    let mut overlay_chunk = RegularFileChunkState::default();
    overlay_chunk.slices.insert(
        SliceId(0),
        SliceRecord {
            slice_id: SliceId(0),
            order: SliceOrder(0),
            range: SliceRange::new(0, midpoint).unwrap(),
            payload: Some(PayloadRef::new_partial(21_001, midpoint)),
            payload_state: PayloadRefState::LocalOnly,
        },
    );
    overlay_chunk.slices.insert(
        SliceId(1),
        SliceRecord {
            slice_id: SliceId(1),
            order: SliceOrder(1),
            range: SliceRange::new(midpoint, DEFAULT_BLOCK_SIZE).unwrap(),
            payload: Some(PayloadRef::new_partial(21_002, DEFAULT_BLOCK_SIZE - midpoint)),
            payload_state: PayloadRefState::LocalOnly,
        },
    );
    overlay_chunk.refresh_fragmentation_metrics();
    set_regular_file_chunk_rows(&engine, attr.ino, &[(ChunkId(0), overlay_chunk)], &[]);

    let fragmented_spans = engine
        .lookup_regular_file_slices(attr.ino, 0, u64::from(DEFAULT_BLOCK_SIZE))
        .unwrap();
    assert_eq!(
        fragmented_spans
            .iter()
            .filter(|span| span.payload.is_some())
            .count(),
        2
    );
    let unlinked = engine.unlink_open_handle(parent, name).unwrap();
    assert_eq!(unlinked.ino, attr.ino);

    let touched = engine.recover_undo_logs().unwrap();
    assert!(touched.contains(&parent));
    assert!(matches!(
        engine.get_attr(attr.ino),
        Err(MetaError::InodeNotFound(_))
    ));
    let pending_deletions: std::collections::BTreeSet<_> = engine
        .get_pending_deletions()
        .unwrap()
        .into_iter()
        .map(|(object_id, _)| object_id)
        .collect();
    assert_eq!(
        pending_deletions,
        std::collections::BTreeSet::from([21_001, 21_002])
    );
}

#[test]
fn test_recover_undo_logs_cleans_stale_deferred_undo_record() {
    let engine = temp_engine();

    let stale = UndoLogRecord {
        op_id: 9_999_001,
        kind: UndoLogKind::DeferredDelete,
        phase: UndoLogPhase::Started,
        ino: 424_242,
        parent: ROOT_INO,
        name: b"stale-deferred-undo.txt".to_vec(),
        created_at: 0,
    };
    engine.append_undo_log(&stale).unwrap();
    assert!(
        engine
            .list_undo_logs()
            .unwrap()
            .iter()
            .any(|r| r.op_id == stale.op_id)
    );

    let touched = engine.recover_undo_logs().unwrap();
    assert!(touched.is_empty());
    assert!(
        !engine
            .list_undo_logs()
            .unwrap()
            .iter()
            .any(|r| r.op_id == stale.op_id)
    );
}

#[test]
fn test_recover_undo_logs_replays_pending_and_deferred_mixed() {
    let engine = temp_engine();

    let pending_ino = engine.next_inode().unwrap();
    let pending_name = b"mixed-pending-create.txt";
    let intent = PendingCreateRecord {
        ino: pending_ino,
        parent: ROOT_INO,
        name: pending_name.to_vec(),
        kind: FileType::RegularFile,
        created_at: 0,
    };
    engine.add_pending_create(&intent).unwrap();
    engine
        .add_entry(
            ROOT_INO,
            pending_name,
            &DirEntryValue {
                ino: pending_ino,
                kind: FileType::RegularFile,
            },
        )
        .unwrap();
    assert!(engine.lookup(ROOT_INO, pending_name).is_ok());
    assert!(engine.get_attr(pending_ino).is_err());

    let deferred_name = b"mixed-deferred-delete.txt";
    let deferred_attr = engine
        .create_file(ROOT_INO, deferred_name, 1000, 1000, 0o644)
        .unwrap();
    engine.unlink_open_handle(ROOT_INO, deferred_name).unwrap();
    assert!(
        engine
            .list_deferred_deletes()
            .unwrap()
            .iter()
            .any(|r| r.ino == deferred_attr.ino)
    );

    let touched = engine.recover_undo_logs().unwrap();
    assert!(touched.contains(&ROOT_INO));

    assert!(engine.lookup(ROOT_INO, pending_name).is_err());
    assert!(engine.list_pending_creates().unwrap().is_empty());
    assert!(matches!(
        engine.get_attr(deferred_attr.ino),
        Err(MetaError::InodeNotFound(_))
    ));
    assert!(
        !engine
            .list_deferred_deletes()
            .unwrap()
            .iter()
            .any(|r| r.ino == deferred_attr.ino)
    );
    assert!(engine.list_undo_logs().unwrap().is_empty());
}

#[test]
fn test_recover_undo_logs_replays_deferred_from_replaying_phase() {
    let engine = temp_engine();

    let attr = engine
        .create_file(ROOT_INO, b"replaying-phase.txt", 1000, 1000, 0o644)
        .unwrap();
    let ino = attr.ino;
    engine
        .unlink_open_handle(ROOT_INO, b"replaying-phase.txt")
        .unwrap();
    assert!(
        engine
            .list_deferred_deletes()
            .unwrap()
            .iter()
            .any(|r| r.ino == ino)
    );

    engine
        .remove_undo_logs_for(UndoLogKind::DeferredDelete, ino)
        .unwrap();
    let replaying = UndoLogRecord {
        op_id: 9_999_111,
        kind: UndoLogKind::DeferredDelete,
        phase: UndoLogPhase::Replaying,
        ino,
        parent: ROOT_INO,
        name: b"replaying-phase.txt".to_vec(),
        created_at: 0,
    };
    engine.append_undo_log(&replaying).unwrap();

    let touched = engine.recover_undo_logs().unwrap();
    assert!(touched.contains(&ROOT_INO));
    assert!(matches!(
        engine.get_attr(ino),
        Err(MetaError::InodeNotFound(_))
    ));
    assert!(
        !engine
            .list_deferred_deletes()
            .unwrap()
            .iter()
            .any(|r| r.ino == ino)
    );
    assert!(
        !engine
            .list_undo_logs()
            .unwrap()
            .iter()
            .any(|r| r.kind == UndoLogKind::DeferredDelete && r.ino == ino)
    );
}

#[test]
fn test_recover_undo_logs_replays_pending_from_replaying_phase() {
    let engine = temp_engine();

    let ino = engine.next_inode().unwrap();
    let name = b"pending-replaying-phase.txt";
    let intent = PendingCreateRecord {
        ino,
        parent: ROOT_INO,
        name: name.to_vec(),
        kind: FileType::RegularFile,
        created_at: 0,
    };
    engine.add_pending_create(&intent).unwrap();
    engine
        .add_entry(
            ROOT_INO,
            name,
            &DirEntryValue {
                ino,
                kind: FileType::RegularFile,
            },
        )
        .unwrap();
    assert!(engine.lookup(ROOT_INO, name).is_ok());
    assert!(engine.get_attr(ino).is_err());

    engine
        .remove_undo_logs_for(UndoLogKind::PendingCreate, ino)
        .unwrap();
    let replaying = UndoLogRecord {
        op_id: 9_999_121,
        kind: UndoLogKind::PendingCreate,
        phase: UndoLogPhase::Replaying,
        ino,
        parent: ROOT_INO,
        name: name.to_vec(),
        created_at: 0,
    };
    engine.append_undo_log(&replaying).unwrap();

    let touched = engine.recover_undo_logs().unwrap();
    assert!(touched.contains(&ROOT_INO));
    assert!(engine.lookup(ROOT_INO, name).is_err());
    assert!(engine.list_pending_creates().unwrap().is_empty());
    assert!(
        !engine
            .list_undo_logs()
            .unwrap()
            .iter()
            .any(|r| r.kind == UndoLogKind::PendingCreate && r.ino == ino)
    );
}

#[test]
fn test_remove_undo_logs_for_marks_completed_until_cleanup() {
    let engine = temp_engine();

    let ino = engine.next_inode().unwrap();
    let record = UndoLogRecord {
        op_id: 9_999_131,
        kind: UndoLogKind::PendingCreate,
        phase: UndoLogPhase::Started,
        ino,
        parent: ROOT_INO,
        name: b"completed-lifecycle.txt".to_vec(),
        created_at: 0,
    };
    engine.append_undo_log(&record).unwrap();

    engine
        .remove_undo_logs_for(UndoLogKind::PendingCreate, ino)
        .unwrap();
    let logs_after_mark = engine.list_undo_logs().unwrap();
    let completed = logs_after_mark
        .iter()
        .find(|r| r.kind == UndoLogKind::PendingCreate && r.ino == ino)
        .expect("record should remain until cleanup");
    assert_eq!(completed.phase, UndoLogPhase::Completed);

    engine.cleanup_stale_undo_logs().unwrap();
    assert!(
        !engine
            .list_undo_logs()
            .unwrap()
            .iter()
            .any(|r| r.kind == UndoLogKind::PendingCreate && r.ino == ino)
    );
}

#[test]
fn test_remove_deferred_delete_performs_post_cleanup_of_completed_undo() {
    let engine = temp_engine();

    let attr = engine
        .create_file(ROOT_INO, b"deferred-completed.txt", 1000, 1000, 0o644)
        .unwrap();
    let ino = attr.ino;
    engine
        .unlink_open_handle(ROOT_INO, b"deferred-completed.txt")
        .unwrap();

    engine.remove_deferred_delete(ino).unwrap();
    assert!(
        !engine
            .list_undo_logs()
            .unwrap()
            .iter()
            .any(|r| r.kind == UndoLogKind::DeferredDelete && r.ino == ino)
    );
}

#[test]
fn test_remove_pending_create_performs_post_cleanup_of_completed_undo() {
    let engine = temp_engine();

    let ino = engine.next_inode().unwrap();
    let intent = PendingCreateRecord {
        ino,
        parent: ROOT_INO,
        name: b"pending-completed.txt".to_vec(),
        kind: FileType::RegularFile,
        created_at: 0,
    };
    engine.add_pending_create(&intent).unwrap();

    engine.remove_pending_create(ino).unwrap();
    assert!(
        !engine
            .list_pending_creates()
            .unwrap()
            .iter()
            .any(|r| r.ino == ino)
    );
    assert!(
        !engine
            .list_undo_logs()
            .unwrap()
            .iter()
            .any(|r| r.kind == UndoLogKind::PendingCreate && r.ino == ino)
    );
}

#[test]
fn test_cleanup_stale_undo_logs_removes_completed_even_if_live_rows_exist() {
    let engine = temp_engine();

    let pending_ino = engine.next_inode().unwrap();
    let pending_intent = PendingCreateRecord {
        ino: pending_ino,
        parent: ROOT_INO,
        name: b"live-pending-completed-undo.txt".to_vec(),
        kind: FileType::RegularFile,
        created_at: 0,
    };
    engine.add_pending_create(&pending_intent).unwrap();
    engine
        .remove_undo_logs_for(UndoLogKind::PendingCreate, pending_ino)
        .unwrap();

    let deferred_ino = engine.next_inode().unwrap();
    let deferred = DeferredDeleteRecord {
        ino: deferred_ino,
        parent: ROOT_INO,
        name: b"live-deferred-completed-undo.txt".to_vec(),
        created_at: 0,
    };
    engine.add_deferred_delete(&deferred).unwrap();
    engine
        .append_undo_log(&UndoLogRecord {
            op_id: 9_999_201,
            kind: UndoLogKind::DeferredDelete,
            phase: UndoLogPhase::Started,
            ino: deferred_ino,
            parent: ROOT_INO,
            name: deferred.name.clone(),
            created_at: 0,
        })
        .unwrap();
    engine
        .remove_undo_logs_for(UndoLogKind::DeferredDelete, deferred_ino)
        .unwrap();

    let before = engine.list_undo_logs().unwrap();
    assert!(before.iter().any(|r| {
        r.kind == UndoLogKind::PendingCreate
            && r.ino == pending_ino
            && r.phase == UndoLogPhase::Completed
    }));
    assert!(before.iter().any(|r| {
        r.kind == UndoLogKind::DeferredDelete
            && r.ino == deferred_ino
            && r.phase == UndoLogPhase::Completed
    }));
    assert!(
        engine
            .list_pending_creates()
            .unwrap()
            .iter()
            .any(|r| r.ino == pending_ino)
    );
    assert!(
        engine
            .list_deferred_deletes()
            .unwrap()
            .iter()
            .any(|r| r.ino == deferred_ino)
    );

    engine.cleanup_stale_undo_logs().unwrap();
    let after = engine.list_undo_logs().unwrap();
    assert!(
        !after
            .iter()
            .any(|r| r.kind == UndoLogKind::PendingCreate && r.ino == pending_ino)
    );
    assert!(
        !after
            .iter()
            .any(|r| r.kind == UndoLogKind::DeferredDelete && r.ino == deferred_ino)
    );
}

#[test]
fn test_repeated_pending_and_deferred_cycles_do_not_accumulate_undo_logs() {
    let engine = temp_engine();

    for i in 0..16u64 {
        let pending_ino = engine.next_inode().unwrap();
        let pending_intent = PendingCreateRecord {
            ino: pending_ino,
            parent: ROOT_INO,
            name: format!("loop-pending-{i}.txt").into_bytes(),
            kind: FileType::RegularFile,
            created_at: 0,
        };
        engine.add_pending_create(&pending_intent).unwrap();
        engine.remove_pending_create(pending_ino).unwrap();

        let deferred_name = format!("loop-deferred-{i}.txt");
        let attr = engine
            .create_file(ROOT_INO, deferred_name.as_bytes(), 1000, 1000, 0o644)
            .unwrap();
        engine
            .unlink_open_handle(ROOT_INO, deferred_name.as_bytes())
            .unwrap();
        engine.remove_deferred_delete(attr.ino).unwrap();
    }

    assert!(
        engine.list_undo_logs().unwrap().is_empty(),
        "undo log should remain empty after repeated completed-cleanup cycles"
    );
}

#[test]
fn redb_recovery_process_exit_recovers_metadata_barrier_and_consistent_volatile_tail() {
    const CHILD_PATH: &str = "STUDIOFS_TEST_METADATA_CRASH_PATH";
    const INTERRUPTED: i32 = 41;
    const BEFORE: &[u8] = b"before-rename";
    const AFTER: &[u8] = b"after-rename";
    const OBJECT_ID: u64 = 701;

    if let Some(path) = std::env::var_os(CHILD_PATH) {
        let writer =
            RedbMetaEngine::open_relaxed_with_interval_for_test(path, Duration::from_secs(3600));
        writer.init_root(0, 0).unwrap();
        let file = writer.create_file(ROOT_INO, BEFORE, 0, 0, 0o644).unwrap();
        writer
            .stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(OBJECT_ID, 4))
            .unwrap();
        let next_event = writer.get_counter(NEXT_EVENT_SEQ).unwrap();
        writer.set_counter("crash-barrier-next-event", next_event).unwrap();
        assert!(writer.relaxed_pending_for_test());
        writer.sync_local_metadata().unwrap();
        assert!(!writer.relaxed_pending_for_test());

        writer.rename(ROOT_INO, BEFORE, ROOT_INO, AFTER).unwrap();
        assert!(writer.relaxed_pending_for_test());
        assert_eq!(writer.immediate_barriers_for_test(), 1);
        // Keep redb open so process exit cannot run its clean-close bookkeeping.
        std::process::exit(INTERRUPTED);
    }

    let dir = studiofs_test_support::workspace_target_tempdir("redb-durability-crash-");
    let path = dir.path().join("metadata.redb");
    let output = studiofs_test_support::output_within(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "redb_engine::tests::redb_recovery_process_exit_recovers_metadata_barrier_and_consistent_volatile_tail",
            ])
            .env(CHILD_PATH, &path),
        Duration::from_secs(60),
    );
    assert_eq!(output.status.code(), Some(INTERRUPTED), "{output:?}");

    let reopened = RedbMetaEngine::open(&path).unwrap();
    let entries = reopened.readdir(ROOT_INO).unwrap();
    assert_eq!(entries.len(), 1, "rename must leave exactly one binding");
    let entry = &entries[0];
    let barrier_end = reopened.get_counter("crash-barrier-next-event").unwrap();
    assert!(barrier_end > 1);
    let recovered_end = reopened.get_counter(NEXT_EVENT_SEQ).unwrap();
    assert!(recovered_end >= barrier_end);
    let rename_events = reopened.read_events_range(barrier_end, recovered_end).unwrap();
    // A volatile rename may disappear. If it survives, its journal must agree.
    if entry.name == BEFORE {
        assert_eq!(recovered_end, barrier_end);
        assert!(rename_events.is_empty());
    } else {
        assert_eq!(entry.name, AFTER);
        assert!(rename_events.iter().any(|event| matches!(
            event,
            MetaEvent::RenameEntry { name, new_name, .. } if name == BEFORE && new_name == AFTER
        )));
    }
    assert_eq!(reopened.get_attr(entry.ino).unwrap().ino, entry.ino);
    let slices = reopened
        .lookup_regular_file_chunk_slices(entry.ino, ChunkId(0), SliceRange::new(0, 4).unwrap())
        .unwrap();
    assert_eq!(slices.len(), 1);
    assert_eq!(slices[0].payload.as_ref().unwrap().object_id, OBJECT_ID);

    reopened.create_file(ROOT_INO, b"next", 0, 0, 0o644).unwrap();
    assert!(reopened.get_counter(NEXT_EVENT_SEQ).unwrap() > recovered_end);
    assert_eq!(
        reopened.read_events_range(recovered_end, recovered_end + 1).unwrap().len(),
        1
    );
}

#[test]
fn recover_undo_logs_keeps_rebound_inode_while_attributes_reconcile() {
    let engine = temp_engine();
    let name = b"reconciled";
    let attr = engine.create_file(ROOT_INO, name, 0, 0, 0o644).unwrap();
    let entry = engine.lookup(ROOT_INO, name).unwrap();
    engine.unlink_open_handle(ROOT_INO, name).unwrap();
    engine.add_entry(ROOT_INO, name, &entry).unwrap();
    engine.remove_attr(attr.ino).unwrap();
    let sequence = engine.get_counter(NEXT_EVENT_SEQ).unwrap();

    assert!(engine.recover_undo_logs().unwrap().is_empty());
    assert_eq!(engine.get_counter(NEXT_EVENT_SEQ).unwrap(), sequence);
    assert_eq!(
        engine.finalize_orphan_inode(attr.ino, 0).unwrap(),
        crate::engine::OrphanInodeFinalization::Live
    );
    engine.set_attr(&attr).unwrap();
    engine.recover_undo_logs().unwrap();
    assert_eq!(engine.lookup(ROOT_INO, name).unwrap().ino, attr.ino);
    assert_eq!(engine.get_attr(attr.ino).unwrap().ino, attr.ino);
    assert!(engine.list_deferred_deletes().unwrap().is_empty());
}

#[test]
fn test_recover_pending_create_requires_matching_entry_kind() {
    let engine = temp_engine();
    let ino = engine.next_inode().unwrap();
    let name = b"pending";
    engine
        .add_pending_create(&PendingCreateRecord {
            ino,
            parent: ROOT_INO,
            name: name.to_vec(),
            kind: FileType::RegularFile,
            created_at: 0,
        })
        .unwrap();
    engine
        .add_entry(
            ROOT_INO,
            name,
            &DirEntryValue {
                ino,
                kind: FileType::Directory,
            },
        )
        .unwrap();

    assert!(engine.recover_pending_creates().unwrap().is_empty());
    assert_eq!(engine.lookup(ROOT_INO, name).unwrap().ino, ino);
}

#[test]
fn orphan_finalization_uses_exact_merged_ownership_before_display_filtering() {
    use crate::engine::OrphanInodeFinalization;

    for (overlay, tombstone, bound) in [
        (None, false, true),
        (Some(77), false, true),
        (Some(88), false, false),
        (None, true, false),
    ] {
        let engine = temp_engine();
        engine.set_remote_namespace_visibility_filter(true).unwrap();
        let txn = engine.begin_write_txn().unwrap();
        let entry = |ino| DirEntryValue {
            ino,
            kind: FileType::RegularFile,
        };
        RedbMetaEngine::set_base_dentry_in_txn(&txn, ROOT_INO, b"MiXeD", &entry(77)).unwrap();
        if let Some(ino) = overlay {
            RedbMetaEngine::set_dentry_in_txn(&txn, ROOT_INO, b"MiXeD", &entry(ino)).unwrap();
        }
        if tombstone {
            RedbMetaEngine::remove_dentry_overlay_in_txn(&txn, ROOT_INO, b"MiXeD").unwrap();
        }
        txn.commit().unwrap();
        let sequence = engine.get_counter(NEXT_EVENT_SEQ).unwrap();
        assert_eq!(engine.has_authoritative_binding(77).unwrap(), bound);
        assert_eq!(
            engine.finalize_orphan_inode(77, 0).unwrap() == OrphanInodeFinalization::Live,
            bound
        );
        assert_eq!(engine.get_counter(NEXT_EVENT_SEQ).unwrap(), sequence);
    }
}

#[test]
fn dangling_repair_requires_exact_spelling_and_missing_attributes() {
    let engine = temp_engine();
    let attr = engine.create_file(ROOT_INO, b"MiXeD", 0, 0, 0o644).unwrap();
    assert!(
        engine
            .remove_dangling_entry_if_matches(ROOT_INO, b"MiXeD", attr.ino)
            .unwrap()
            .is_none()
    );
    engine.remove_attr(attr.ino).unwrap();
    let sequence = engine.get_counter(NEXT_EVENT_SEQ).unwrap();
    assert!(engine.remove_entry(ROOT_INO, b"mixed").is_err());
    assert!(
        engine
            .remove_entry_if_matches(ROOT_INO, b"mixed", attr.ino)
            .unwrap()
            .is_none()
    );
    assert!(
        engine
            .remove_dangling_entry_if_matches(ROOT_INO, b"mixed", attr.ino)
            .unwrap()
            .is_none()
    );
    assert_eq!(engine.get_counter(NEXT_EVENT_SEQ).unwrap(), sequence);
    assert_eq!(engine.lookup(ROOT_INO, b"MiXeD").unwrap().ino, attr.ino);
    assert!(
        engine
            .remove_dangling_entry_if_matches(ROOT_INO, b"MiXeD", attr.ino)
            .unwrap()
            .is_some()
    );
    assert_eq!(engine.get_counter(NEXT_EVENT_SEQ).unwrap(), sequence + 1);
}

#[test]
fn test_recover_pending_create_preserves_imported_binding() {
    let engine = temp_engine();
    let ino = engine.next_inode().unwrap();
    let name = b"imported";
    let kind = FileType::RegularFile;
    engine
        .add_pending_create(&PendingCreateRecord {
            ino,
            parent: ROOT_INO,
            name: name.to_vec(),
            kind,
            created_at: 0,
        })
        .unwrap();
    let txn = engine.begin_write_txn().unwrap();
    RedbMetaEngine::set_base_dentry_in_txn(&txn, ROOT_INO, name, &DirEntryValue { ino, kind })
        .unwrap();
    txn.commit().unwrap();

    assert!(engine.recover_pending_creates().unwrap().is_empty());
    assert_eq!(engine.lookup(ROOT_INO, name).unwrap().ino, ino);
}

#[test]
fn test_recover_pending_create_reveals_different_imported_binding() {
    let engine = temp_engine();
    let name = b"shared";
    let ino = engine.next_inode().unwrap();
    let kind = FileType::RegularFile;
    engine
        .add_pending_create(&PendingCreateRecord {
            ino,
            parent: ROOT_INO,
            name: name.to_vec(),
            kind,
            created_at: 0,
        })
        .unwrap();
    engine
        .add_entry(ROOT_INO, name, &DirEntryValue { ino, kind })
        .unwrap();

    let imported = engine.next_inode().unwrap();
    let txn = engine.begin_write_txn().unwrap();
    RedbMetaEngine::set_base_dentry_in_txn(
        &txn,
        ROOT_INO,
        name,
        &DirEntryValue {
            ino: imported,
            kind,
        },
    )
    .unwrap();
    txn.commit().unwrap();
    assert_eq!(engine.lookup(ROOT_INO, name).unwrap().ino, ino);
    let sequence = engine.get_counter(NEXT_EVENT_SEQ).unwrap();

    assert_eq!(engine.recover_pending_creates().unwrap(), vec![ROOT_INO]);
    assert_eq!(engine.lookup(ROOT_INO, name).unwrap().ino, imported);
    assert!(engine.entry_bindings_for_inode(ino).unwrap().is_empty());
    assert!(engine.has_authoritative_binding(imported).unwrap());
    assert!(engine.local_overlay_dentries().unwrap().is_empty());
    assert!(engine.list_pending_creates().unwrap().is_empty());
    assert!(engine.recover_pending_creates().unwrap().is_empty());
    assert_eq!(engine.get_counter(NEXT_EVENT_SEQ).unwrap(), sequence);
}
