#[test]
fn pruning_invalid_event_keeps_event_rows_and_floor_unchanged() {
    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let path = dir.path().join("metadata.redb");
    let engine = RedbMetaEngine::open(&path).expect("open redb metadata");
    {
        let txn = engine
            .begin_write_txn()
            .expect("begin event setup transaction");
        {
            let mut events = txn.open_table(EVENT_LOG_TABLE).expect("open event log");
            let valid_prefix =
                crate::events::encode_event(&crate::events::MetaEvent::RemoveEntry {
                    parent: ROOT_INO,
                    name: b"locally-removed".to_vec(),
                })
                .expect("encode valid reducer event");
            events
                .insert(1, valid_prefix.as_slice())
                .expect("insert valid event before malformed event");
            events
                .insert(2, b"malformed-event".as_slice())
                .expect("insert malformed event");
        }
        {
            let mut counters = txn.open_table(COUNTERS_TABLE).expect("open counters");
            counters
                .insert(NEXT_EVENT_SEQ, 3)
                .expect("set next event sequence");
        }
        txn.commit().expect("commit event setup");
    }

    let error = engine
        .prune_local_event_log_before(3, 2)
        .expect_err("malformed events must stop pruning");
    assert!(
        error
            .to_string()
            .contains("unknown legacy MetaEvent ordinal"),
        "unexpected error: {error}"
    );

    let txn = engine.begin_read_txn().expect("read after failed prune");
    let events = txn.open_table(EVENT_LOG_TABLE).expect("open event log");
    let sequences: Vec<_> = events
        .iter()
        .expect("iterate retained events")
        .map(|row| row.expect("read event row").0.value())
        .collect();
    assert_eq!(
        sequences,
        vec![1, 2],
        "failed pruning must retain every row"
    );
    drop(events);
    drop(txn);
    assert_eq!(
        engine
            .get_counter(crate::schema::counters::LOCAL_EVENT_LOG_PRUNED_THROUGH_SEQ)
            .expect("read prune floor"),
        0,
        "failed pruning must not advance the floor"
    );
    assert!(
        engine
            .export_snapshot()
            .expect("export unchanged reducer state")
            .local_dentry_mutations
            .is_empty(),
        "failed pruning must not persist a partial reducer state"
    );
}

#[test]
fn pruned_local_dentry_mutation_survives_redb_reopen() {
    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let path = dir.path().join("metadata.redb");
    let key = encode_dentry_key(ROOT_INO, b"locally-removed");
    {
        let engine = RedbMetaEngine::open(&path).expect("open redb metadata");
        let txn = engine
            .begin_write_txn()
            .expect("begin event setup transaction");
        {
            let mut events = txn.open_table(EVENT_LOG_TABLE).expect("open event log");
            let event = crate::events::encode_event(&crate::events::MetaEvent::RemoveEntry {
                parent: ROOT_INO,
                name: b"locally-removed".to_vec(),
            })
            .expect("encode remove event");
            events
                .insert(1, event.as_slice())
                .expect("insert remove event");
        }
        {
            let mut counters = txn.open_table(COUNTERS_TABLE).expect("open counters");
            counters
                .insert(NEXT_EVENT_SEQ, 2)
                .expect("set next event sequence");
        }
        txn.commit().expect("commit event setup");

        let batch = engine
            .prune_local_event_log_before(2, 1)
            .expect("prune acknowledged remove event");
        assert_eq!(batch.rows, 1);
        assert_eq!(
            engine
                .export_snapshot()
                .expect("export local reducer state")
                .local_dentry_mutations,
            vec![(key.clone(), LocalDentryMutation::Removed as u8)]
        );
    }

    let reopened = RedbMetaEngine::open(&path).expect("reopen redb metadata");
    assert_eq!(
        reopened
            .export_snapshot()
            .expect("export reopened reducer state")
            .local_dentry_mutations,
        vec![(key, LocalDentryMutation::Removed as u8)]
    );
    assert_eq!(
        reopened
            .local_storage_diagnostics()
            .expect("read reducer diagnostics")
            .expect("writable local diagnostics")
            .local_dentry_mutation_baseline_rows,
        Some(1)
    );
}

#[test]
fn local_snapshot_rejects_legacy_pruned_log_without_dentry_baseline() {
    let engine = temp_engine();
    let mut snapshot = engine.export_snapshot().unwrap();
    snapshot.counters.push((
        crate::schema::counters::LOCAL_EVENT_LOG_PRUNED_THROUGH_SEQ.to_string(),
        1,
    ));

    assert!(matches!(engine.import_snapshot(&snapshot), Err(MetaError::Storage(_))));
    snapshot.counters.push((
        crate::schema::counters::LOCAL_DENTRY_MUTATION_BASELINE_VERSION.to_string(),
        1,
    ));
    engine
        .import_snapshot(&snapshot)
        .expect("an empty but covered dentry baseline is valid");
}

#[test]
fn local_snapshot_rejects_invalid_dentry_mutation_rows() {
    let engine = temp_engine();
    let key = encode_dentry_key(ROOT_INO, b"local-authority");
    let counters = vec![
        (
            crate::schema::counters::LOCAL_EVENT_LOG_PRUNED_THROUGH_SEQ.to_string(),
            1,
        ),
        (
            crate::schema::counters::LOCAL_DENTRY_MUTATION_BASELINE_VERSION.to_string(),
            1,
        ),
    ];

    for state in [0, 3, 255] {
        let snapshot = RedbSnapshot {
            counters: counters.clone(),
            local_dentry_mutations: vec![(key.clone(), state)],
            ..RedbSnapshot::default()
        };
        assert!(matches!(
            engine.import_snapshot(&snapshot),
            Err(MetaError::Storage(_))
        ));
    }

    let malformed_key = RedbSnapshot {
        counters,
        local_dentry_mutations: vec![(b"short".to_vec(), LocalDentryMutation::Removed as u8)],
        ..RedbSnapshot::default()
    };
    assert!(matches!(
        engine.import_snapshot(&malformed_key),
        Err(MetaError::Storage(_))
    ));
}

#[test]
fn remote_snapshot_modes_do_not_replace_local_dentry_baseline() {
    let local_key = encode_dentry_key(ROOT_INO, b"local-authority");
    let remote_key = encode_dentry_key(ROOT_INO, b"remote-authority");
    let marker = crate::schema::counters::LOCAL_DENTRY_MUTATION_BASELINE_VERSION;
    let local_snapshot = RedbSnapshot {
        counters: vec![
            (
                crate::schema::counters::LOCAL_EVENT_LOG_PRUNED_THROUGH_SEQ.to_string(),
                1,
            ),
            (marker.to_string(), 1),
        ],
        local_dentry_mutations: vec![(local_key.clone(), LocalDentryMutation::Removed as u8)],
        ..RedbSnapshot::default()
    };
    let remote_snapshot = RedbSnapshot {
        counters: vec![(marker.to_string(), 99)],
        local_dentry_mutations: vec![(remote_key, LocalDentryMutation::Removed as u8)],
        ..RedbSnapshot::default()
    };

    let local = temp_engine();
    local
        .import_snapshot(&local_snapshot)
        .expect("import local reducer baseline");
    assert!(
        local
            .export_remote_snapshot()
            .expect("export remote snapshot")
            .local_dentry_mutations
            .is_empty(),
        "remote snapshots must not publish a local reducer baseline"
    );
    assert_eq!(
        local
            .export_remote_snapshot()
            .unwrap()
            .counters
            .iter()
            .find(|(name, _)| name == marker),
        None,
        "remote snapshots must not publish local baseline coverage"
    );

    local
        .import_remote_snapshot_preserving_local_state(&remote_snapshot)
        .expect("preserve local state while importing remote snapshot");
    assert_eq!(
        local
            .export_snapshot()
            .expect("export preserved local baseline")
            .local_dentry_mutations,
        local_snapshot.local_dentry_mutations
    );
    assert_eq!(local.get_counter(marker).unwrap(), 1);
    local
        .import_remote_snapshot_preserving_local_event_log(&remote_snapshot)
        .expect("preserve local baseline with event log");
    assert_eq!(
        local
            .export_snapshot()
            .expect("export baseline preserved with event log")
            .local_dentry_mutations,
        local_snapshot.local_dentry_mutations
    );
    assert_eq!(local.get_counter(marker).unwrap(), 1);

    local
        .import_remote_snapshot(&remote_snapshot)
        .expect("replace local state from remote snapshot");
    assert!(
        local
            .export_snapshot()
            .expect("export remote replacement state")
            .local_dentry_mutations
            .is_empty(),
        "remote replacement must clear local reducer baseline"
    );
    assert_eq!(local.get_counter(marker).unwrap(), 0);
}

#[test]
fn remote_snapshot_export_ignores_invalid_local_dentry_mutation_rows() {
    let engine = temp_engine();
    let txn = engine.begin_write_txn().unwrap();
    {
        let mut baseline = txn.open_table(LOCAL_DENTRY_MUTATIONS_TABLE).unwrap();
        baseline.insert(&b"not-a-dentry-key"[..], 255).unwrap();
    }
    txn.commit().unwrap();

    let snapshot = engine
        .export_remote_snapshot()
        .expect("local reducer corruption must not block remote checkpoint export");

    assert!(snapshot.local_dentry_mutations.is_empty());
}

#[test]
fn serving_checkpoint_export_rejects_malformed_dentry_values() {
    let engine = temp_engine();
    let key = encode_dentry_key(ROOT_INO, b"corrupt-checkpoint-entry");
    let txn = engine.begin_write_txn().unwrap();
    {
        let mut dentries = txn.open_table(DENTRIES_TABLE).unwrap();
        dentries.insert(key.as_slice(), b"".as_slice()).unwrap();
    }
    txn.commit().unwrap();

    let error = engine.export_serving_checkpoint_bytes().unwrap_err();
    assert!(matches!(error, MetaError::Serialization(_)));
    assert!(
        error
            .to_string()
            .contains("checkpoint dentry projection decode failed"),
        "export must identify the failed projection: {error}"
    );
    let message = error.to_string();
    assert!(message.contains(&format!("parent {ROOT_INO}")));
    assert!(!message.contains("corrupt-checkpoint-entry"));
    assert_eq!(message.matches("serialization error:").count(), 1);
}

#[test]
fn serving_checkpoint_export_rejects_malformed_dentry_keys() {
    for len in 0..8 {
        let engine = temp_engine();
        let bytes = encode(&DirEntryValue {
            ino: ROOT_INO,
            kind: FileType::Directory,
        })
        .unwrap();
        let txn = engine.begin_write_txn().unwrap();
        {
            let mut dentries = txn.open_table(DENTRIES_TABLE).unwrap();
            dentries
                .insert(&b"invalid"[..len], bytes.as_slice())
                .unwrap();
        }
        txn.commit().unwrap();

        assert!(
            matches!(
                engine.export_serving_checkpoint_bytes(),
                Err(MetaError::Storage(_))
            ),
            "a {len}-byte dentry key must fail export"
        );
    }
}

#[test]
fn serving_checkpoint_export_preserves_names_and_filters_drafts() {
    let engine = temp_engine();
    let directory = engine
        .create_dir(ROOT_INO, b"ordinary-directory", 0, 0, 0o755)
        .unwrap();
    let draft = engine
        .create_file(ROOT_INO, b"hidden-draft", 0, 0, 0o644)
        .unwrap();
    let published = engine
        .create_file(directory.ino, b"published-file", 0, 0, 0o644)
        .unwrap();
    engine
        .stage_payload_slice(published.ino, 0, &PayloadRef::new_partial(90_001, 4096))
        .unwrap();
    assert!(
        engine
            .mark_regular_file_overlay_object_uploaded_if_matches(published.ino, 0, 90_001)
            .unwrap()
    );
    assert!(
        engine
            .publish_regular_file_overlay_to_base_if_matches(published.ino, 0)
            .unwrap()
    );

    let bytes = engine.export_serving_checkpoint_bytes().unwrap();
    let checkpoint = crate::snapshot::ServingCheckpoint::decode(&bytes).unwrap();
    assert_eq!(checkpoint.dentries.len(), 2);
    for (parent, name, ino) in [
        (ROOT_INO, b"ordinary-directory".as_slice(), directory.ino),
        (directory.ino, b"published-file".as_slice(), published.ino),
    ] {
        let expected_key = encode_dentry_key(parent, name);
        let (_, bytes) = checkpoint
            .dentries
            .iter()
            .find(|(key, _)| key == &expected_key)
            .expect("checkpoint must contain the expected dentry");
        assert_eq!(decode::<DirEntryValue>(bytes).unwrap().ino, ino);
    }
    assert!(!checkpoint.inodes.iter().any(|(ino, _)| *ino == draft.ino));
}

#[test]
fn serving_checkpoint_read_snapshot_exports_only_the_captured_state() {
    let engine = temp_engine();
    for name in [b"checkpoint-before-a".as_slice(), b"checkpoint-before-b"] {
        engine
            .create_dir(ROOT_INO, name, 0, 0, 0o755)
            .expect("create entry before snapshot");
    }

    let snapshot = engine
        .begin_serving_checkpoint_snapshot()
        .expect("capture checkpoint snapshot");
    let captured_event_seq = snapshot
        .get_counter(NEXT_EVENT_SEQ)
        .expect("read captured event sequence");
    for name in [b"checkpoint-after-c".as_slice(), b"checkpoint-after-d"] {
        engine
            .create_dir(ROOT_INO, name, 0, 0, 0o755)
            .expect("create entry after snapshot");
    }
    assert!(
        engine.get_counter(NEXT_EVENT_SEQ).unwrap() > captured_event_seq,
        "writes after capture should advance the live event sequence"
    );
    assert_eq!(
        snapshot.get_counter(NEXT_EVENT_SEQ).unwrap(),
        captured_event_seq,
        "the captured transaction must retain its event sequence"
    );

    let captured_bytes = snapshot
        .export_serving_checkpoint_bytes()
        .expect("export captured checkpoint");
    let captured: crate::snapshot::ServingCheckpoint =
        postcard::from_bytes(&captured_bytes).expect("decode captured checkpoint");
    let contains_name = |checkpoint: &crate::snapshot::ServingCheckpoint, name: &[u8]| {
        checkpoint.dentries.iter().any(|(key, _)| {
            key.windows(name.len())
                .any(|window| window == name)
        })
    };
    for name in [b"checkpoint-before-a".as_slice(), b"checkpoint-before-b"] {
        assert!(contains_name(&captured, name), "captured state must include {name:?}");
    }
    for name in [b"checkpoint-after-c".as_slice(), b"checkpoint-after-d"] {
        assert!(!contains_name(&captured, name), "captured state must exclude {name:?}");
    }

    drop(snapshot);
    let current_bytes = engine
        .export_serving_checkpoint_bytes()
        .expect("export current checkpoint");
    let current: crate::snapshot::ServingCheckpoint =
        postcard::from_bytes(&current_bytes).expect("decode current checkpoint");
    for name in [b"checkpoint-after-c".as_slice(), b"checkpoint-after-d"] {
        assert!(contains_name(&current, name), "current state must include {name:?}");
    }
}

#[test]
fn serving_checkpoint_export_checks_cancellation_during_row_scans() {
    let engine = temp_engine();
    for index in 0..8 {
        engine
            .create_dir(
                ROOT_INO,
                format!("checkpoint-cancel-{index}").as_bytes(),
                0,
                0,
                0o755,
            )
            .expect("create checkpoint row");
    }
    let file = engine
        .create_file(ROOT_INO, b"checkpoint-published.bin", 0, 0, 0o644)
        .expect("create published regular file");
    engine
        .stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(90_001, 4096))
        .expect("stage regular-file payload");
    assert!(
        engine
            .mark_regular_file_overlay_object_uploaded_if_matches(file.ino, 0, 90_001)
            .expect("mark payload uploaded")
    );
    assert!(
        engine
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 0)
            .expect("publish regular-file payload")
    );
    let snapshot = engine
        .begin_serving_checkpoint_snapshot()
        .expect("capture checkpoint snapshot");
    let expected = snapshot
        .export_serving_checkpoint_bytes()
        .expect("export checkpoint without cancellation");
    assert_eq!(
        snapshot
            .export_serving_checkpoint_bytes_with_check(&|| Ok(()))
            .expect("export checkpoint with active checker"),
        expected,
        "checked serialization must preserve the existing checkpoint bytes"
    );

    let checks = std::sync::atomic::AtomicUsize::new(0);
    let cancel_during_scan = || {
        if checks.fetch_add(1, std::sync::atomic::Ordering::Relaxed) >= 8 {
            Err(MetaError::CatchUpCancelled)
        } else {
            Ok(())
        }
    };
    assert!(matches!(
        snapshot.export_serving_checkpoint_bytes_with_check(&cancel_during_scan),
        Err(MetaError::CatchUpCancelled)
    ));
}

#[test]
fn checkpoint_writer_preserves_cancellation_during_large_serialization() {
    let checks = std::sync::atomic::AtomicUsize::new(0);
    let cancel_on_second_chunk = || {
        if checks.fetch_add(1, std::sync::atomic::Ordering::Relaxed) >= 1 {
            Err(MetaError::CatchUpCancelled)
        } else {
            Ok(())
        }
    };
    let mut bytes = Vec::new();
    let mut writer = CheckedCheckpointWriter {
        bytes: &mut bytes,
        check: &cancel_on_second_chunk,
        error: None,
        next_check_at: 0,
    };
    let large_value = vec![0; 128 * 1024];
    assert!(std::io::Write::write_all(&mut writer, &large_value).is_err());
    assert_eq!(writer.bytes.len(), 64 * 1024);
    assert!(matches!(
        writer.error.take(),
        Some(MetaError::CatchUpCancelled)
    ));
    assert!(std::io::Write::write_all(&mut writer, &[0]).is_err());

    writer.error = None;
    writer.bytes.clear();
    writer.next_check_at = 0;
    checks.store(0, std::sync::atomic::Ordering::Relaxed);
    for _ in 0..1024 {
        std::io::Write::write_all(&mut writer, &[0]).expect("write individual postcard byte");
    }
    assert_eq!(checks.load(std::sync::atomic::Ordering::Relaxed), 1);
}

#[test]
fn checkpoint_writer_checks_once_per_byte_interval() {
    let checks = std::cell::Cell::new(0);
    let check = || {
        checks.set(checks.get() + 1);
        Ok(())
    };
    let mut bytes = Vec::new();
    let mut writer = CheckedCheckpointWriter {
        bytes: &mut bytes,
        check: &check,
        error: None,
        next_check_at: 0,
    };
    for _ in 0..=64 * 1024 {
        std::io::Write::write_all(&mut writer, &[0]).expect("write postcard byte");
    }
    assert_eq!(checks.get(), 2, "initial check and one interval check");
}

#[test]
fn checkpoint_writer_checks_before_mixed_writes_exceed_interval() {
    let checks = std::cell::Cell::new(0);
    let check = || {
        checks.set(checks.get() + 1);
        if checks.get() >= 3 {
            Err(MetaError::WorkerShutdownCancelled)
        } else {
            Ok(())
        }
    };
    let mut bytes = Vec::new();
    let mut writer = CheckedCheckpointWriter {
        bytes: &mut bytes,
        check: &check,
        error: None,
        next_check_at: 0,
    };
    std::io::Write::write_all(&mut writer, &[0]).expect("write initial byte");
    std::io::Write::write_all(&mut writer, &vec![0; 64 * 1024]).expect("write full interval");
    assert!(std::io::Write::write_all(&mut writer, &[0]).is_err());
    assert_eq!(writer.bytes.len(), 64 * 1024 + 1);
    assert!(matches!(writer.error, Some(MetaError::WorkerShutdownCancelled)));
}

#[test]
fn remote_snapshot_hides_root_empty_regular_file_draft() {
    let engine = temp_engine();
    engine
        .create_file(ROOT_INO, b"root-empty-draft.bin", 0, 0, 0o644)
        .unwrap();

    let snapshot = engine.export_remote_snapshot().unwrap();
    let remote = temp_engine();
    remote.import_remote_snapshot(&snapshot).unwrap();

    assert!(
        remote.lookup(ROOT_INO, b"root-empty-draft.bin").is_err(),
        "brand-new empty files at root must stay hidden until publication"
    );
}

#[test]
fn import_serving_checkpoint_rebuilds_local_counters() {
    let source = temp_engine();
    let file = source
        .create_file(ROOT_INO, b"discovered.bin", 0, 0, 0o644)
        .unwrap();
    source
        .stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(90_001, 4096))
        .unwrap();
    assert!(
        source
            .mark_regular_file_overlay_object_uploaded_if_matches(file.ino, 0, 90_001)
            .unwrap()
    );
    assert!(
        source
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 0)
            .unwrap()
    );
    let checkpoint = source
        .begin_serving_checkpoint_snapshot()
        .unwrap()
        .export_serving_checkpoint()
        .unwrap();

    let dir = studiofs_test_support::workspace_target_tempdir("serving-checkpoint-");
    let target = RedbMetaEngine::open(dir.path().join("test.db")).unwrap();
    target.import_serving_checkpoint(&checkpoint).unwrap();
    target.init_root(0, 0).unwrap();

    assert_eq!(target.get_counter(counters::NEXT_INODE).unwrap(), file.ino + 1);
    assert_eq!(target.get_counter(counters::TOTAL_INODES).unwrap(), 2);
    assert_eq!(target.get_counter(counters::USED_SPACE).unwrap(), 4096);
    assert!(target.lookup(ROOT_INO, b"discovered.bin").is_ok());
}

fn postgres_test_format_info() -> FormatInfo {
    let mut format_info = test_format_info("discovered");
    format_info.metadata = MetadataConfig {
        redis: None,
        backend: MetadataBackend::Postgres,
        remote: None,
        postgres: Some(PostgresConfig {
            url: "postgres://studiofs@localhost/studiofs".to_string(),
            volume_id: 7,
        }),
    };
    format_info
}

use crate::shared_metadata::replication::local_state::{LOCAL_PG_VERSION_COUNTER, LOCAL_PG_NAMESPACE_VERSION_COUNTER, LOCAL_PG_FRESH_CLIENT_PENDING_COUNTER, LOCAL_PG_RETAINED_RESTORE_OWNER_COUNTER};
use crate::CheckpointDescriptorFailure;

#[test]
fn initialize_discovered_postgres_checkpoint_persists_ready_local_state() {
    let source = temp_engine();
    let checkpoint = source.export_serving_checkpoint_bytes().unwrap();

    let dir = studiofs_test_support::workspace_target_tempdir("discovered-checkpoint-");
    let target = RedbMetaEngine::open_relaxed_for_test(dir.path().join("target.db"));
    let format_info = postgres_test_format_info();

    target
        .initialize_discovered_postgres_checkpoint(&format_info, &checkpoint, 42)
        .unwrap();

    assert_eq!(target.get_attr(ROOT_INO).unwrap().kind, FileType::Directory);
    assert_eq!(
        target.get_counter(LOCAL_PG_VERSION_COUNTER).unwrap(),
        42
    );
    assert_eq!(
        target
            .get_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER)
            .unwrap(),
        42
    );
    assert_eq!(
        target
            .get_counter(LOCAL_PG_FRESH_CLIENT_PENDING_COUNTER)
            .unwrap(),
        1
    );
    assert_eq!(
        target.get_format_info().unwrap().metadata.backend,
        MetadataBackend::Postgres
    );
    assert!(
        !target.relaxed_pending_for_test(),
        "discovered initialization must execute its local durability barrier"
    );
}

#[test]
fn initialize_discovered_postgres_checkpoint_rejects_invalid_root_and_bytes() {
    let format_info = postgres_test_format_info();

    let local_backend_dir = studiofs_test_support::workspace_target_tempdir("discovered-local-");
    let local_backend_target =
        RedbMetaEngine::open(local_backend_dir.path().join("target.db")).unwrap();
    let local_backend_error = local_backend_target
        .initialize_discovered_postgres_checkpoint(&test_format_info("local"), b"invalid", 42)
        .expect_err("local-only format must not use the PostgreSQL bootstrap seam");
    assert!(matches!(
        local_backend_error,
        MetaError::InvalidCheckpointDescriptor {
            reason: CheckpointDescriptorFailure::FormatInfo
        }
    ));

    let empty_dir = studiofs_test_support::workspace_target_tempdir("discovered-empty-");
    let empty_source = RedbMetaEngine::open(empty_dir.path().join("source.db")).unwrap();
    let empty_checkpoint = empty_source.export_serving_checkpoint_bytes().unwrap();
    let empty_target = RedbMetaEngine::open(empty_dir.path().join("target.db")).unwrap();
    assert!(matches!(
        empty_target.initialize_discovered_postgres_checkpoint(
            &format_info,
            &empty_checkpoint,
            42
        ),
        Err(MetaError::InodeNotFound(ROOT_INO))
    ));

    let malformed_target = RedbMetaEngine::open(empty_dir.path().join("malformed.db")).unwrap();
    assert!(matches!(
        malformed_target.initialize_discovered_postgres_checkpoint(&format_info, b"invalid", 42),
        Err(MetaError::InvalidCheckpointDescriptor {
            reason: CheckpointDescriptorFailure::CheckpointBytes
        })
    ));

    let wrong_root_dir = studiofs_test_support::workspace_target_tempdir("discovered-root-");
    let wrong_root_source = RedbMetaEngine::open(wrong_root_dir.path().join("source.db")).unwrap();
    wrong_root_source.init_root(0, 0).unwrap();
    let mut root = wrong_root_source.get_attr(ROOT_INO).unwrap();
    root.kind = FileType::RegularFile;
    wrong_root_source.set_attr(&root).unwrap();
    let wrong_root_checkpoint = wrong_root_source.export_serving_checkpoint_bytes().unwrap();
    let wrong_root_target = RedbMetaEngine::open(wrong_root_dir.path().join("target.db")).unwrap();
    assert!(matches!(
        wrong_root_target.initialize_discovered_postgres_checkpoint(
            &format_info,
            &wrong_root_checkpoint,
            42
        ),
        Err(MetaError::NotADirectory(ROOT_INO))
    ));
}

#[test]
fn initialize_discovered_postgres_checkpoint_rejects_unusable_format_and_version() {
    let source_dir = studiofs_test_support::workspace_target_tempdir("discovered-validation-");
    let source = RedbMetaEngine::open(source_dir.path().join("source.db")).unwrap();
    source.init_root(0, 0).unwrap();
    let checkpoint = source.export_serving_checkpoint_bytes().unwrap();

    let missing_postgres_dir =
        studiofs_test_support::workspace_target_tempdir("discovered-missing-postgres-");
    let missing_postgres_target =
        RedbMetaEngine::open(missing_postgres_dir.path().join("target.db")).unwrap();
    let mut missing_postgres = postgres_test_format_info();
    missing_postgres.metadata.postgres = None;
    assert!(matches!(
        missing_postgres_target.initialize_discovered_postgres_checkpoint(
            &missing_postgres,
            &checkpoint,
            42,
        ),
        Err(MetaError::InvalidCheckpointDescriptor {
            reason: CheckpointDescriptorFailure::FormatInfo
        })
    ));

    let blank_url_dir = studiofs_test_support::workspace_target_tempdir("discovered-blank-url-");
    let blank_url_target = RedbMetaEngine::open(blank_url_dir.path().join("target.db")).unwrap();
    let mut blank_url = postgres_test_format_info();
    blank_url
        .metadata
        .postgres
        .as_mut()
        .unwrap()
        .url = "  ".to_string();
    assert!(matches!(
        blank_url_target.initialize_discovered_postgres_checkpoint(&blank_url, &checkpoint, 42),
        Err(MetaError::InvalidCheckpointDescriptor {
            reason: CheckpointDescriptorFailure::FormatInfo
        })
    ));

    let negative_dir = studiofs_test_support::workspace_target_tempdir("discovered-version-");
    let negative_target = RedbMetaEngine::open(negative_dir.path().join("target.db")).unwrap();
    assert!(matches!(
        negative_target.initialize_discovered_postgres_checkpoint(
            &postgres_test_format_info(),
            &checkpoint,
            -1,
        ),
        Err(MetaError::InvalidCheckpointDescriptor {
            reason: CheckpointDescriptorFailure::Version
        })
    ));
}

#[test]
fn import_remote_snapshot_preserves_fresh_client_pending_marker() {
    let local = temp_engine();
    local
        .set_counter(LOCAL_PG_FRESH_CLIENT_PENDING_COUNTER, 1)
        .unwrap();

    let source = temp_engine();
    let snapshot = source.export_remote_snapshot().unwrap();
    local.import_remote_snapshot(&snapshot).unwrap();

    assert_eq!(
        local
            .get_counter(LOCAL_PG_FRESH_CLIENT_PENDING_COUNTER)
            .unwrap(),
        1,
        "remote serving checkpoint import must retain the unresolved fresh-client gate"
    );
}

#[test]
fn import_remote_snapshot_preserving_local_state_keeps_local_overlay_and_event_log() {
    let local = temp_engine();
    let local_event_start = local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let draft = local
        .create_file(ROOT_INO, b"local-draft.bin", 0, 0, 0o644)
        .unwrap();
    local
        .set_xattr(draft.ino, b"user.color", b"local-blue", 0)
        .unwrap();
    local
        .set_acl_rule(draft.ino, "alice", AccessLevel::ReadWrite)
        .unwrap();
    let link = local
        .create_symlink(ROOT_INO, b"local-link", b"/local/target", 0, 0)
        .unwrap();
    local.set_counter(LOCAL_PG_FLUSHED_EVENT_SEQ, local_event_start)
        .unwrap();
    local.set_counter("pgClientSlotPlusOne", 8).unwrap();
    local
        .set_counter(
            LOCAL_PG_RETAINED_RESTORE_OWNER_COUNTER,
            77,
        )
        .unwrap();
    local.set_counter(counters::NEXT_INODE, 50_000).unwrap();
    let local_event_end = local.get_counter(NEXT_EVENT_SEQ).unwrap();

    let source = temp_engine();
    let remote_file = source
        .create_file(ROOT_INO, b"remote-file.bin", 0, 0, 0o644)
        .unwrap();
    source
        .set_xattr(remote_file.ino, b"user.color", b"remote-red", 0)
        .unwrap();
    source
        .set_acl_rule(remote_file.ino, "alice", AccessLevel::ReadOnly)
        .unwrap();
    source
        .create_symlink(ROOT_INO, b"remote-link", b"/remote/target", 0, 0)
        .unwrap();
    source.set_counter(counters::NEXT_INODE, 7_000).unwrap();
    source.set_counter("pgLastAppliedBatchVersion", 12).unwrap();
    source.set_counter(LOCAL_PG_FLUSHED_EVENT_SEQ, 99).unwrap();
    source.set_counter("pgClientSlotPlusOne", 99).unwrap();
    source
        .set_counter(
            LOCAL_PG_RETAINED_RESTORE_OWNER_COUNTER,
            99,
        )
        .unwrap();
    let snapshot = source.export_snapshot().unwrap();

    local
        .import_remote_snapshot_preserving_local_state(&snapshot)
        .unwrap();

    let local_draft = local.lookup(ROOT_INO, b"local-draft.bin").unwrap();
    assert_eq!(local_draft.ino, draft.ino);
    assert_eq!(
        local.get_xattr(draft.ino, b"user.color").unwrap(),
        Some(b"local-blue".to_vec())
    );
    assert_eq!(
        local.get_acl_rule(draft.ino, "alice").unwrap(),
        Some(AccessLevel::ReadWrite)
    );
    assert_eq!(local.get_symlink_target(link.ino).unwrap(), b"/local/target");
    assert_eq!(local.get_counter(NEXT_EVENT_SEQ).unwrap(), local_event_end);
    assert_eq!(local.get_counter(counters::NEXT_INODE).unwrap(), 50_000);
    assert_eq!(
        local
            .read_events_range(local_event_start, local_event_end)
            .unwrap()
            .len(),
        usize::try_from(local_event_end - local_event_start).unwrap()
    );
    assert_eq!(local.get_counter(LOCAL_PG_FLUSHED_EVENT_SEQ).unwrap(), local_event_start);
    assert_eq!(local.get_counter("pgClientSlotPlusOne").unwrap(), 8);
    assert_eq!(
        local
            .get_counter(LOCAL_PG_RETAINED_RESTORE_OWNER_COUNTER)
            .unwrap(),
        77
    );
    assert_eq!(local.get_counter("pgLastAppliedBatchVersion").unwrap(), 12);
}

#[test]
fn import_remote_snapshot_preserving_local_event_log_replaces_serving_state() {
    let local = temp_engine();
    local
        .create_file(ROOT_INO, b"lost-serving-state.bin", 0, 0, 0o644)
        .unwrap();
    let local_event_end = local.get_counter(NEXT_EVENT_SEQ).unwrap();
    local
        .set_counter(LOCAL_PG_FLUSHED_EVENT_SEQ, local_event_end)
        .unwrap();
    let pruned = local
        .prune_local_event_log_before(local_event_end, 1)
        .unwrap();
    assert_eq!(pruned.rows, 1);
    let prune_floor = local
        .get_counter(crate::schema::counters::LOCAL_EVENT_LOG_PRUNED_THROUGH_SEQ)
        .unwrap();
    let retained_event_start = local.first_event_seq().unwrap().unwrap();
    let retained_events = local
        .read_events_range(retained_event_start, local_event_end)
        .unwrap();
    local
        .set_counter("pgRedbRepairLocalGraphRecoveryPending", 1)
        .unwrap();

    let source = temp_engine();
    source
        .create_file(ROOT_INO, b"remote-authoritative.bin", 0, 0, 0o644)
        .unwrap();
    let snapshot = source.export_snapshot().unwrap();

    local
        .import_remote_snapshot_preserving_local_event_log(&snapshot)
        .unwrap();

    assert!(
        local.lookup(ROOT_INO, b"lost-serving-state.bin").is_err(),
        "repair import must still replace the stale serving namespace"
    );
    assert!(
        local.lookup(ROOT_INO, b"remote-authoritative.bin").is_ok(),
        "repair import must install the authoritative remote namespace"
    );
    assert_eq!(local.get_counter(NEXT_EVENT_SEQ).unwrap(), local_event_end);
    assert_eq!(local.first_event_seq().unwrap(), Some(retained_event_start));
    assert_eq!(
        local
            .read_events_range(retained_event_start, local_event_end)
            .unwrap(),
        retained_events,
        "repair import must retain the unpruned local event suffix"
    );
    assert_eq!(
        local.get_counter(LOCAL_PG_FLUSHED_EVENT_SEQ).unwrap(),
        local_event_end,
        "repair import must not reopen acknowledged local metadata"
    );
    assert_eq!(
        local
            .get_counter(crate::schema::counters::LOCAL_EVENT_LOG_PRUNED_THROUGH_SEQ)
            .unwrap(),
        prune_floor,
        "repair import must retain the durable local prune floor"
    );
    assert_eq!(
        local
            .get_counter("pgRedbRepairLocalGraphRecoveryPending")
            .unwrap(),
        1,
        "the repair marker must survive snapshot replacement until recovery completes"
    );
}

#[test]
fn import_remote_snapshot_preserving_local_state_keeps_local_deletes_hidden() {
    let source = temp_engine();
    let remote_file = source
        .create_file(ROOT_INO, b"remote-delete-me.bin", 0, 0, 0o644)
        .unwrap();
    mark_empty_file_published(&source, remote_file.ino);
    let snapshot = source.export_snapshot().unwrap();

    let local = temp_engine();
    local.import_snapshot(&snapshot).unwrap();
    local.unlink(ROOT_INO, b"remote-delete-me.bin").unwrap();

    local
        .import_remote_snapshot_preserving_local_state(&snapshot)
        .unwrap();

    assert!(local.lookup(ROOT_INO, b"remote-delete-me.bin").is_err());
    assert!(local.get_attr(remote_file.ino).is_err());
}

#[test]
fn test_referenced_object_ids_include_committed_blocks() {
    let engine = temp_engine();

    let attr = engine
        .create_file(ROOT_INO, b"refs.bin", 1000, 1000, 0o644)
        .unwrap();
    let ino = attr.ino;

    engine
        .stage_payload_slice(ino, 0, &PayloadRef::new_partial(21, 4096))
        .unwrap();
    assert!(
        engine
            .mark_regular_file_overlay_object_uploaded_if_matches(ino, 0, 21)
            .unwrap()
    );
    assert!(
        engine
            .publish_regular_file_overlay_to_base_if_matches(ino, 0)
            .unwrap()
    );
    engine
        .stage_payload_slice(ino, 1, &PayloadRef::new_partial(22, 4096))
        .unwrap();

    let refs = engine.get_referenced_object_ids().unwrap();
    assert!(refs.contains(&21));
    assert!(refs.contains(&22));
    assert_eq!(refs.len(), 2);
}

fn unix_now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::SystemTime::UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or(0)
}

#[test]
fn sfs316_reachability_reports_active_base_and_overlay() {
    let fixture = ContractCoreFixture::new("sfs316-reachability").expect("create contract fixture");
    let engine = fixture.meta();

    let file = engine
        .create_file(ROOT_INO, b"reachability.bin", 1000, 1000, 0o644)
        .unwrap();
    let mut attr = engine.get_attr(file.ino).unwrap();
    attr.size = 4096;
    attr.content_epoch = 1;
    engine.set_attr(&attr).unwrap();

    engine
        .stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(31, 4096))
        .unwrap();
    assert!(
        engine
            .mark_regular_file_overlay_object_uploaded_if_matches(file.ino, 1, 31)
            .unwrap()
    );
    assert!(
        engine
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .unwrap()
    );
    let mut attr = engine.get_attr(file.ino).unwrap();
    attr.content_epoch = 2;
    engine.set_attr(&attr).unwrap();
    engine
        .stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(32, 4096))
        .unwrap();

    let diagnostics = fixture
        .assert_invariants("sfs316 active graph")
        .expect("contract invariants");
    let referenced: std::collections::BTreeSet<_> =
        diagnostics.referenced_object_ids.iter().copied().collect();
    assert_eq!(
        referenced,
        std::collections::BTreeSet::from([31, 32]),
        "snapshot-pinned base and active overlay objects should be reachable: {diagnostics}"
    );
    assert!(
        diagnostics
            .object_graphs
            .iter()
            .any(|graph| graph.ino == file.ino
                && graph.object_usage.contains(&(31, 4096))
                && graph.object_usage.contains(&(32, 4096))),
        "object graph diagnostics should name active base and overlay objects: {diagnostics}"
    );
}

#[test]
fn sfs316_publish_queues_displaced_objects_and_reachability_scan_is_idempotent() {
    let fixture =
        ContractCoreFixture::new("sfs316-pending-deletion").expect("create contract fixture");
    let engine = fixture.meta();

    let file = engine
        .create_file(ROOT_INO, b"overwrite.bin", 1000, 1000, 0o644)
        .unwrap();
    let mut attr = engine.get_attr(file.ino).unwrap();
    attr.size = 4096;
    attr.content_epoch = 1;
    engine.set_attr(&attr).unwrap();
    engine
        .stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(41, 4096))
        .unwrap();
    assert!(
        engine
            .mark_regular_file_overlay_object_uploaded_if_matches(file.ino, 1, 41)
            .unwrap()
    );
    assert!(
        engine
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .unwrap()
    );

    let mut attr = engine.get_attr(file.ino).unwrap();
    attr.content_epoch = 2;
    engine.set_attr(&attr).unwrap();
    engine
        .stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(42, 4096))
        .unwrap();
    assert!(
        engine
            .mark_regular_file_overlay_object_uploaded_if_matches(file.ino, 2, 42)
            .unwrap()
    );
    let before_publish = unix_now_secs();
    assert!(
        engine
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 2)
            .unwrap()
    );
    let after_publish = unix_now_secs();

    let first_refs = engine.get_referenced_object_ids().unwrap();
    let first_pending = engine.get_pending_deletions().unwrap();
    let second_refs = engine.get_referenced_object_ids().unwrap();
    let second_pending = engine.get_pending_deletions().unwrap();

    assert_eq!(
        first_refs, second_refs,
        "reachability scans must be idempotent"
    );
    assert_eq!(
        first_pending, second_pending,
        "pending deletion scans must be idempotent"
    );
    assert!(
        first_refs.contains(&42),
        "replacement object should be reachable after publish"
    );
    assert!(
        !first_refs.contains(&41),
        "displaced object should leave the live graph"
    );
    assert!(
        first_pending
            .iter()
            .any(|(object_id, _timestamp)| *object_id == 41),
        "displaced object should be moved to pending deletion"
    );
    let displaced_timestamp = first_pending
        .iter()
        .find_map(|(object_id, timestamp)| (*object_id == 41).then_some(*timestamp))
        .expect("displaced object pending deletion timestamp");
    assert!(
        (before_publish..=after_publish).contains(&displaced_timestamp),
        "pending deletion timestamp should be recorded when the displaced object is queued"
    );

    let diagnostics = fixture
        .assert_invariants("sfs316 displaced object pending deletion")
        .expect("contract invariants");
    assert!(
        diagnostics
            .pending_deletions
            .iter()
            .any(|(object_id, _timestamp)| *object_id == 41),
        "diagnostics should identify pending deletion object IDs: {diagnostics}"
    );
}

#[test]
fn sfs316_delete_before_publish_tombstone_does_not_publish_deleted_content() {
    let fixture =
        ContractCoreFixture::new("sfs316-delete-before-publish").expect("create contract fixture");
    let engine = fixture.meta();

    let file = engine
        .create_file(ROOT_INO, b"deleted-local.bin", 1000, 1000, 0o644)
        .unwrap();
    let mut attr = engine.get_attr(file.ino).unwrap();
    attr.size = 4096;
    attr.content_epoch = 1;
    engine.set_attr(&attr).unwrap();
    engine
        .stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(51, 4096))
        .unwrap();
    assert!(
        engine
            .mark_regular_file_overlay_object_uploaded_if_matches(file.ino, 1, 51)
            .unwrap()
    );

    let before_unlink = unix_now_secs();
    engine.unlink(ROOT_INO, b"deleted-local.bin").unwrap();
    let after_unlink = unix_now_secs();

    assert!(
        !engine
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .unwrap(),
        "deleted-before-publish inode must not publish its uploaded overlay"
    );
    let lifecycle = engine.get_inode_lifecycle(file.ino).unwrap().unwrap();
    assert_eq!(lifecycle.state, InodeLifecycleState::DeletedBeforePublish);
    assert_eq!(lifecycle.deferred_cleanup_object_ids, vec![51]);
    assert!(
        !engine.get_referenced_object_ids().unwrap().contains(&51),
        "deleted-before-publish payload should not remain in the live graph"
    );
    let pending_deletions = engine.get_pending_deletions().unwrap();
    let deleted_before_publish_timestamp = pending_deletions
        .iter()
        .find_map(|(object_id, timestamp)| (*object_id == 51).then_some(*timestamp))
        .expect("deleted-before-publish object pending deletion timestamp");
    assert!(
        (before_unlink..=after_unlink).contains(&deleted_before_publish_timestamp),
        "uploaded deleted-before-publish payload should be queued for cleanup"
    );
}

#[test]
fn test_regular_file_graph_tables_roundtrip_and_project_remote_overlay() {
    let engine = temp_engine();

    let attr = engine
        .create_file(ROOT_INO, b"graph.bin", 1000, 1000, 0o644)
        .unwrap();
    let ino = attr.ino;

    let mut overlay_slices = BTreeMap::new();
    overlay_slices.insert(
        SliceId(1),
        SliceRecord::new(
            SliceId(1),
            SliceOrder(1),
            SliceRange::new(0, 4096).expect("valid overlay slice"),
            PayloadRef::new_partial(301, 4096),
        ),
    );
    let overlay_chunk = RegularFileChunkState {
        next_slice_id: SliceId(2),
        next_slice_order: SliceOrder(2),
        slices: overlay_slices,
        fragmentation: ChunkFragmentationCounters {
            live_slices: 1,
            tombstone_slices: 0,
            overlapping_slices: 0,
            fragmented_bytes: 4096,
        },
    };

    let mut overlay_state = RegularFileOverlayState::default();
    overlay_state
        .chunks
        .insert(ChunkId(11), overlay_chunk.clone());

    let mut base_slices = BTreeMap::new();
    let mut base_slice = SliceRecord::new(
        SliceId(3),
        SliceOrder(3),
        SliceRange::new(0, 4096).expect("valid base slice"),
        PayloadRef::new_partial(401, 4096),
    );
    base_slice.payload_state = PayloadRefState::Published;
    base_slices.insert(SliceId(3), base_slice);
    let base_chunk = RegularFileChunkState {
        next_slice_id: SliceId(4),
        next_slice_order: SliceOrder(4),
        slices: base_slices,
        fragmentation: ChunkFragmentationCounters {
            live_slices: 1,
            tombstone_slices: 0,
            overlapping_slices: 0,
            fragmented_bytes: 4096,
        },
    };

    let mut base_state = RegularFileBaseState::default();
    base_state.chunks.insert(ChunkId(11), base_chunk.clone());

    let overlay_bytes = encode(&overlay_chunk).expect("encode overlay chunk");
    let base_bytes = encode(&base_chunk).expect("encode base chunk");
    let chunk_key = encode_regular_file_chunk_key(ino, ChunkId(11));

    let txn = engine.begin_write_txn().unwrap();
    {
        let mut overlay_table = txn.open_table(REGULAR_FILE_OVERLAY_TABLE).unwrap();
        overlay_table
            .insert(chunk_key.as_slice(), overlay_bytes.as_slice())
            .unwrap();

        let mut base_table = txn.open_table(REGULAR_FILE_BASE_TABLE).unwrap();
        base_table
            .insert(chunk_key.as_slice(), base_bytes.as_slice())
            .unwrap();
    }
    txn.commit().unwrap();

    assert!(engine.local_overlay_inodes().unwrap().contains(&ino));

    let snapshot = engine.export_snapshot().unwrap();
    assert_eq!(
        snapshot.regular_file_overlay,
        vec![(
            ino,
            encode(&overlay_state).expect("encode overlay snapshot")
        )]
    );
    assert_eq!(
        snapshot.regular_file_base,
        vec![(ino, encode(&base_state).expect("encode base snapshot"))]
    );
    let mut chunks = Vec::new();
    engine
        .visit_regular_file_base_chunks(|ino, chunk| chunks.push((ino, chunk)))
        .unwrap();
    assert_eq!(chunks, vec![(ino, base_chunk.clone())]);
    let imported = temp_engine();
    imported.import_snapshot(&snapshot).unwrap();

    let txn = imported.begin_read_txn().unwrap();
    let overlay_table = txn.open_table(REGULAR_FILE_OVERLAY_TABLE).unwrap();
    let overlay_row = overlay_table
        .get(chunk_key.as_slice())
        .unwrap()
        .expect("imported overlay row");
    let imported_overlay: RegularFileChunkState =
        decode(overlay_row.value()).expect("decode imported overlay");
    assert_eq!(imported_overlay, overlay_chunk);

    let base_table = txn.open_table(REGULAR_FILE_BASE_TABLE).unwrap();
    let base_row = base_table
        .get(chunk_key.as_slice())
        .unwrap()
        .expect("imported base row");
    let imported_base: RegularFileChunkState =
        decode(base_row.value()).expect("decode imported base");
    assert_eq!(imported_base, base_chunk);

    let remote_snapshot = engine.export_remote_snapshot().unwrap();
    assert_eq!(
        remote_snapshot.regular_file_overlay,
        remote_snapshot.regular_file_base
    );
    assert_eq!(
        remote_snapshot.regular_file_base,
        snapshot.regular_file_base
    );
    let used_space = remote_snapshot
        .counters
        .iter()
        .find(|(name, _)| name.as_str() == counters::USED_SPACE)
        .map(|(_, value)| *value)
        .expect("used space counter");
    assert_eq!(used_space, 4096);
}

#[test]
fn test_import_snapshot_rebuilds_pending_compaction_rows() {
    let source = temp_engine();
    let file = source
        .create_file(ROOT_INO, b"snapshot-pending.bin", 1000, 1000, 0o644)
        .unwrap();
    let ino = file.ino;

    let mut chunk_slices = BTreeMap::new();
    chunk_slices.insert(
        SliceId(1),
        SliceRecord::new(
            SliceId(1),
            SliceOrder(1),
            SliceRange::new(0, 4096).expect("first slice"),
            PayloadRef::new_partial(1001, 4096),
        ),
    );
    chunk_slices.insert(
        SliceId(2),
        SliceRecord::new(
            SliceId(2),
            SliceOrder(2),
            SliceRange::new(0, 4096).expect("shadowed slice"),
            PayloadRef::new_partial(1002, 4096),
        ),
    );
    let mut overlay_state = RegularFileOverlayState::default();
    overlay_state.chunks.insert(
        ChunkId(4),
        RegularFileChunkState {
            next_slice_id: SliceId(3),
            next_slice_order: SliceOrder(3),
            slices: chunk_slices,
            fragmentation: ChunkFragmentationCounters {
                live_slices: 2,
                tombstone_slices: 0,
                overlapping_slices: 1,
                fragmented_bytes: 4096,
            },
        },
    );

    let txn = source.begin_write_txn().unwrap();
    {
        let mut overlay = txn.open_table(REGULAR_FILE_OVERLAY_TABLE).unwrap();
        let key = encode_regular_file_chunk_key(ino, ChunkId(4));
        let bytes = encode(&overlay_state.chunks[&ChunkId(4)]).unwrap();
        overlay.insert(key.as_slice(), bytes.as_slice()).unwrap();
    }
    txn.commit().unwrap();

    let snapshot = source.export_snapshot().unwrap();

    let target = temp_engine();
    set_regular_file_pending_compaction_rows(&target, ino, &[ChunkId(99)]);

    target.import_snapshot(&snapshot).unwrap();

    let txn = target.begin_read_txn().unwrap();
    let pending = txn
        .open_table(PENDING_REGULAR_FILE_COMPACTION_TABLE)
        .unwrap();
    assert!(
        pending
            .get(encode_regular_file_chunk_key(ino, ChunkId(99)).as_slice())
            .unwrap()
            .is_none()
    );
    assert!(
        pending
            .get(encode_regular_file_chunk_key(ino, ChunkId(4)).as_slice())
            .unwrap()
            .is_some()
    );
}

#[test]
fn test_import_snapshot_keeps_unpublished_regular_file_visible() {
    let source = temp_engine();
    let file = source
        .create_file(ROOT_INO, b"snapshot-local-only.bin", 1000, 1000, 0o644)
        .unwrap();
    let mut attr = source.get_attr(file.ino).unwrap();
    attr.size = 4096;
    attr.content_epoch = 1;
    source.set_attr(&attr).unwrap();
    let block = PayloadRef::new_partial(40_001, 4096);
    source.stage_payload_slice(file.ino, 0, &block).unwrap();

    let snapshot = source.export_snapshot().unwrap();
    let imported = temp_engine();
    imported.import_snapshot(&snapshot).unwrap();

    let imported_file = imported
        .lookup(ROOT_INO, b"snapshot-local-only.bin")
        .unwrap();
    assert_eq!(imported_file.ino, file.ino);
    let imported_attr = imported.get_attr(imported_file.ino).unwrap();
    assert_eq!(imported_attr.size, 4096);
    assert_eq!(imported_attr.committed_size, 0);
    assert_eq!(imported_attr.upload_state, UploadState::Uploading);
    let imported_spans = imported
        .lookup_regular_file_slices(imported_file.ino, 0, imported_attr.size)
        .unwrap();
    assert_eq!(imported_spans.len(), 1);
    assert_eq!(
        imported_spans[0]
            .payload
            .as_ref()
            .expect("imported local-only slice")
            .object_id,
        block.object_id
    );
}

#[test]
fn test_redb_snapshot_defaults_missing_regular_file_fields() {
    let snapshot_json = r#"{
        "settings": [],
        "counters": [],
        "inodes": [],
        "dentries": [],
        "pending_deletions": [],
        "symlinks": [],
        "xattrs": [],
        "acl_rules": [],
        "event_log": []
    }"#;
    let snapshot: RedbSnapshot = serde_json::from_slice(snapshot_json.as_bytes()).unwrap();
    assert!(snapshot.regular_file_overlay.is_empty());
    assert!(snapshot.regular_file_base.is_empty());
    assert!(snapshot.local_dentry_mutations.is_empty());
}

#[test]
fn test_regular_file_graph_rows_removed_on_unlink() {
    let engine = temp_engine();

    let attr = engine
        .create_file(ROOT_INO, b"unlink-graph.bin", 1000, 1000, 0o644)
        .unwrap();
    let ino = attr.ino;

    let mut chunk = RegularFileChunkState::default();
    chunk.insert_slice(SliceRecord::new(
        SliceId(1),
        SliceOrder(1),
        SliceRange::new(0, 4096).expect("valid slice"),
        PayloadRef::new_partial(777, 4096),
    ));
    let chunk_key = encode_regular_file_chunk_key(ino, ChunkId(0));
    let chunk_bytes = encode(&chunk).expect("encode chunk state");

    let txn = engine.begin_write_txn().unwrap();
    {
        let mut overlay_table = txn.open_table(REGULAR_FILE_OVERLAY_TABLE).unwrap();
        overlay_table
            .insert(chunk_key.as_slice(), chunk_bytes.as_slice())
            .unwrap();

        let mut base_table = txn.open_table(REGULAR_FILE_BASE_TABLE).unwrap();
        base_table
            .insert(chunk_key.as_slice(), chunk_bytes.as_slice())
            .unwrap();
    }
    txn.commit().unwrap();

    engine.unlink(ROOT_INO, b"unlink-graph.bin").unwrap();

    let txn = engine.begin_read_txn().unwrap();
    let overlay_table = txn.open_table(REGULAR_FILE_OVERLAY_TABLE).unwrap();
    assert!(overlay_table.get(chunk_key.as_slice()).unwrap().is_none());
    let base_table = txn.open_table(REGULAR_FILE_BASE_TABLE).unwrap();
    assert!(base_table.get(chunk_key.as_slice()).unwrap().is_none());
}
