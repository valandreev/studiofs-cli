use super::*;
use redb::{BackendError, StorageBackend};
use std::sync::atomic::{AtomicU64, Ordering};

#[test]
fn set_helpers_clear_preexisting_tombstones() {
    let engine = temp_engine();
    let attr = engine
        .create_symlink(ROOT_INO, b"restored", b"/original-target", 1000, 1000)
        .unwrap();
    let entry = DirEntryValue {
        ino: attr.ino,
        kind: FileType::Symlink,
    };
    let dentry_key = encode_dentry_key(ROOT_INO, b"restored");
    let xattr_key = encode_xattr_key(attr.ino, b"user.color");
    let txn = engine.begin_write_txn().unwrap();
    txn.open_table(INODE_TOMBSTONES_TABLE)
        .unwrap()
        .insert(attr.ino, 1)
        .unwrap();
    txn.open_table(DENTRY_TOMBSTONES_TABLE)
        .unwrap()
        .insert(dentry_key.as_slice(), 1)
        .unwrap();
    txn.open_table(SYMLINK_TOMBSTONES_TABLE)
        .unwrap()
        .insert(attr.ino, 1)
        .unwrap();
    txn.open_table(XATTR_TOMBSTONES_TABLE)
        .unwrap()
        .insert(xattr_key.as_slice(), 1)
        .unwrap();

    RedbMetaEngine::set_inode_in_txn(&txn, &attr).unwrap();
    RedbMetaEngine::set_dentry_in_txn(&txn, ROOT_INO, b"restored", &entry).unwrap();
    RedbMetaEngine::set_symlink_in_txn(&txn, attr.ino, b"/restored-target").unwrap();
    RedbMetaEngine::set_xattr_in_txn(&txn, attr.ino, b"user.color", b"blue").unwrap();
    txn.commit().unwrap();

    let read = engine.begin_read_txn().unwrap();
    assert!(
        read.open_table(INODE_TOMBSTONES_TABLE)
            .unwrap()
            .get(attr.ino)
            .unwrap()
            .is_none()
    );
    assert!(
        read.open_table(DENTRY_TOMBSTONES_TABLE)
            .unwrap()
            .get(dentry_key.as_slice())
            .unwrap()
            .is_none()
    );
    assert!(
        read.open_table(SYMLINK_TOMBSTONES_TABLE)
            .unwrap()
            .get(attr.ino)
            .unwrap()
            .is_none()
    );
    assert!(
        read.open_table(XATTR_TOMBSTONES_TABLE)
            .unwrap()
            .get(xattr_key.as_slice())
            .unwrap()
            .is_none()
    );
    drop(read);

    assert_eq!(engine.get_attr(attr.ino).unwrap(), attr);
    assert_eq!(engine.lookup(ROOT_INO, b"restored").unwrap().ino, attr.ino);
    assert_eq!(
        engine.get_symlink_target(attr.ino).unwrap(),
        b"/restored-target"
    );
    assert_eq!(
        engine.get_xattr(attr.ino, b"user.color").unwrap(),
        Some(b"blue".to_vec())
    );
}

// redb 4.3-5.0 branch-page discriminant from tree_store/btree_base.rs.
const BRANCH_PAGE_TYPE: u8 = 2;

#[derive(Clone, Debug, Default)]
struct RemoveFaultBackend {
    inner: Arc<redb::backends::InMemoryBackend>,
    last_branch_read: Arc<AtomicU64>,
    corrupt_read_at: Arc<AtomicU64>,
}

impl StorageBackend for RemoveFaultBackend {
    fn len(&self) -> Result<u64, BackendError> {
        self.inner.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        self.inner.read(offset, out)?;
        if out.first() == Some(&BRANCH_PAGE_TYPE) {
            self.last_branch_read.store(offset, Ordering::SeqCst);
            if self.corrupt_read_at.load(Ordering::SeqCst) == offset {
                // redb 4.3-5.0 branch layout: 8-byte header, per-child 16-byte
                // checksums, then 8-byte pointers. Give child 0 an invalid
                // page order, as in redb's corrupted_btree_descent regression.
                // Only the read buffer changes; stored bytes remain intact.
                let header = out.get(2..4).ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "redb branch header is truncated",
                    )
                })?;
                let num_keys = usize::from(u16::from_le_bytes([header[0], header[1]]));
                let first_child = 8 + 16 * (num_keys + 1);
                let target = out.get_mut(first_child + 7).ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "redb branch child pointer is outside the read buffer",
                    )
                })?;
                if self
                    .corrupt_read_at
                    .compare_exchange(offset, u64::MAX, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                {
                    *target |= 0xF8;
                }
            }
        }
        Ok(())
    }

    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        self.inner.set_len(len)
    }

    fn sync_data(&self) -> Result<(), BackendError> {
        self.inner.sync_data()
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        self.inner.write(offset, data)
    }
}

fn removal_fault_engine(backend: &RemoveFaultBackend) -> RedbMetaEngine {
    let db = Database::builder()
        .set_cache_size(0)
        .create_with_backend(backend.clone())
        .unwrap();
    RedbMetaEngine {
        db: Some(Arc::new(RwLock::new(db))),
        read_only_db: None,
        metadata_path: PathBuf::new(),
        tier_capture: Default::default(),
        local_storage_compaction: Mutex::default(),
        local_event_log_prune: Mutex::default(),
        local_storage_page_stats: Mutex::default(),
        local_storage_page_stats_refresh: Mutex::default(),
        write_metrics: Arc::new(MetadataWriteMetrics::default()),
        relaxed_durability: None,
        write_txn_lock: Arc::new(Mutex::new(())),
        scratch_mutation_lock: Mutex::new(()),
        scratch_replay_merge_generation: std::sync::atomic::AtomicU64::new(0),
        scratch_index: RwLock::new(scratch::ScratchIndex::default()),
        scratch_cache_dir: RwLock::new(None),
        settings_cache: Mutex::default(),
        invalidation_journal: Mutex::default(),
        invalidation_notify: Arc::new(tokio::sync::Notify::new()),
        publication_progress: Arc::default(),
        allocator_state_write_hook: Mutex::new(None),
    }
}

fn acl_removal_fault_fixture(
    fault_table: TableDefinition<&[u8], u8>,
) -> (RedbMetaEngine, RemoveFaultBackend, Vec<u8>) {
    let backend = RemoveFaultBackend::default();
    let engine = removal_fault_engine(&backend);
    let key = encode_acl_rule_key(ROOT_INO, "principal-0000");
    let txn = engine.begin_write_txn().unwrap();
    {
        let root = encode(&InodeAttr::new_dir(ROOT_INO, ROOT_INO, 0, 0, 0o755)).unwrap();
        txn.open_table(INODES_TABLE)
            .unwrap()
            .insert(ROOT_INO, root.as_slice())
            .unwrap();
        txn.open_table(BASE_INODES_TABLE).unwrap();
        txn.open_table(INODE_TOMBSTONES_TABLE).unwrap();
        txn.open_table(INODE_LIFECYCLE_TABLE).unwrap();
        txn.open_table(SETTINGS_TABLE).unwrap();
        txn.open_table(EVENT_LOG_TABLE).unwrap();
        txn.open_table(ACL_RULE_TOMBSTONES_TABLE).unwrap();
        txn.open_table(ACL_RULES_TABLE)
            .unwrap()
            .insert(key.as_slice(), AccessLevel::ReadOnly as u8)
            .unwrap();
        let mut table = txn.open_table(fault_table).unwrap();
        for index in 0..1024 {
            let key = encode_acl_rule_key(ROOT_INO, &format!("principal-{index:04}"));
            table
                .insert(key.as_slice(), AccessLevel::ReadOnly as u8)
                .unwrap();
        }
        txn.open_table(COUNTERS_TABLE)
            .unwrap()
            .insert(NEXT_EVENT_SEQ, 7)
            .unwrap();
    }
    txn.commit().unwrap();
    let read = engine.begin_read_txn().unwrap();
    assert!(
        read.open_table(fault_table)
            .unwrap()
            .get(key.as_slice())
            .unwrap()
            .is_some()
    );
    drop(read);
    let branch = backend.last_branch_read.load(Ordering::SeqCst);
    assert_ne!(branch, 0, "fixture must have an ACL branch page");
    backend.corrupt_read_at.store(branch, Ordering::SeqCst);
    (engine, backend, key)
}

#[test]
fn append_event_accepts_last_sequence_and_rejects_overflow_without_mutation() {
    let engine = temp_engine();
    engine.set_counter(NEXT_EVENT_SEQ, u64::MAX - 1).unwrap();
    let event = MetaEvent::SetAttr {
        attr: engine.get_attr(ROOT_INO).unwrap(),
    };

    let txn = engine.begin_write_txn().unwrap();
    RedbMetaEngine::append_event_in_txn(&txn, &event).unwrap();
    txn.commit().unwrap();

    assert_eq!(engine.get_counter(NEXT_EVENT_SEQ).unwrap(), u64::MAX);
    {
        let read = engine.begin_read_txn().unwrap();
        assert!(
            read.open_table(EVENT_LOG_TABLE)
                .unwrap()
                .get(u64::MAX - 1)
                .unwrap()
                .is_some()
        );
    }

    let txn = engine.begin_write_txn().unwrap();
    let error = RedbMetaEngine::append_event_in_txn(&txn, &event)
        .expect_err("event sequence allocation at u64::MAX must fail");
    // Commit deliberately to prove the rejected append wrote no partial records;
    // aborting here would hide mutations made before returning the error.
    txn.commit().unwrap();

    assert!(
        matches!(&error, MetaError::Storage(message) if message.contains("event sequence") && message.contains("overflow")),
        "{error:?}"
    );
    assert_eq!(engine.get_counter(NEXT_EVENT_SEQ).unwrap(), u64::MAX);
    let read = engine.begin_read_txn().unwrap();
    let events = read.open_table(EVENT_LOG_TABLE).unwrap();
    assert!(events.get(u64::MAX - 1).unwrap().is_some());
    assert!(events.get(u64::MAX).unwrap().is_none());
}

#[test]
fn namespace_create_rolls_back_when_event_sequence_overflows() {
    let engine = temp_engine();
    engine.set_counter(NEXT_EVENT_SEQ, u64::MAX - 1).unwrap();
    let root_before = engine.get_attr(ROOT_INO).unwrap();

    let result = engine.create_file_with_ino(
        u64::MAX - 100,
        ROOT_INO,
        b"event-overflow.txt",
        1000,
        1000,
        0o644,
    );

    let error = result.expect_err("namespace creation must roll back after event overflow");
    assert!(
        matches!(&error, MetaError::Storage(message) if message.contains("event sequence") && message.contains("overflow")),
        "{error:?}"
    );
    assert!(engine.lookup(ROOT_INO, b"event-overflow.txt").is_err());
    assert!(engine.get_attr(u64::MAX - 100).is_err());
    assert_eq!(engine.get_attr(ROOT_INO).unwrap(), root_before);
    assert_eq!(engine.get_counter(NEXT_EVENT_SEQ).unwrap(), u64::MAX - 1);
    let read = engine.begin_read_txn().unwrap();
    let events = read.open_table(EVENT_LOG_TABLE).unwrap();
    assert!(events.get(u64::MAX - 1).unwrap().is_none());
    assert!(events.get(u64::MAX).unwrap().is_none());
}

#[test]
fn namespace_create_checks_total_inode_overflow_before_writing_namespace_state() {
    let engine = temp_engine();
    engine
        .set_counter(counters::TOTAL_INODES, u64::MAX - 1)
        .unwrap();
    let last_valid = engine
        .create_file_with_ino(
            100_000,
            ROOT_INO,
            b"last-valid-inode-count.txt",
            1000,
            1000,
            0o644,
        )
        .expect("incrementing the total inode count from MAX-1 must succeed");

    assert_eq!(last_valid.ino, 100_000);
    assert_eq!(
        engine.get_counter(counters::TOTAL_INODES).unwrap(),
        u64::MAX
    );
    assert_eq!(
        engine
            .lookup(ROOT_INO, b"last-valid-inode-count.txt")
            .unwrap()
            .ino,
        last_valid.ino
    );
    let next_event_seq = engine.get_counter(NEXT_EVENT_SEQ).unwrap();
    let root_at_limit = engine.get_attr(ROOT_INO).unwrap();

    let error = engine
        .create_file_with_ino(
            100_001,
            ROOT_INO,
            b"overflow-inode-count.txt",
            1000,
            1000,
            0o644,
        )
        .expect_err("creating an inode when the total inode counter is MAX must fail");

    assert!(
        matches!(&error, MetaError::Storage(message) if message.contains("total inodes") && message.contains("overflow")),
        "{error:?}"
    );
    assert_eq!(
        engine.get_counter(counters::TOTAL_INODES).unwrap(),
        u64::MAX
    );
    assert!(
        engine
            .lookup(ROOT_INO, b"overflow-inode-count.txt")
            .is_err()
    );
    assert!(engine.get_attr(100_001).is_err());
    // The total-inode guard rejects before namespace or journal writes;
    // these assertions verify early rejection, not rollback of prior writes.
    assert_eq!(engine.get_attr(ROOT_INO).unwrap(), root_at_limit);
    assert_eq!(engine.get_counter(NEXT_EVENT_SEQ).unwrap(), next_event_seq);
    let read = engine.begin_read_txn().unwrap();
    assert!(
        read.open_table(EVENT_LOG_TABLE)
            .unwrap()
            .get(next_event_seq)
            .unwrap()
            .is_none()
    );
}

#[test]
fn pending_create_undo_id_overflow_preserves_existing_undo_record() {
    let engine = temp_engine();
    engine
        .set_counter(NEXT_UNDO_OP_ID_COUNTER, u64::MAX)
        .unwrap();
    let existing_undo = UndoLogRecord {
        op_id: u64::MAX,
        kind: UndoLogKind::PendingCreate,
        phase: UndoLogPhase::Started,
        ino: 70_001,
        parent: ROOT_INO,
        name: b"existing-undo.txt".to_vec(),
        created_at: 0,
    };
    engine.append_undo_log(&existing_undo).unwrap();

    let pending = PendingCreateRecord {
        ino: 70_002,
        parent: ROOT_INO,
        name: b"rejected-pending-create.txt".to_vec(),
        kind: FileType::RegularFile,
        created_at: 0,
    };
    let error = engine
        .add_pending_create(&pending)
        .expect_err("a saturated undo operation ID counter must reject pending create");

    assert!(
        matches!(&error, MetaError::Storage(message) if message.contains("undo op ID allocation overflow")),
        "{error:?}"
    );
    assert_eq!(
        engine.get_counter(NEXT_UNDO_OP_ID_COUNTER).unwrap(),
        u64::MAX
    );
    assert!(engine.list_pending_creates().unwrap().is_empty());
    assert_eq!(engine.list_undo_logs().unwrap(), vec![existing_undo]);
}

#[test]
fn replica_removal_error_aborts_prior_metadata_writes() {
    let backend = RemoveFaultBackend::default();
    let engine = removal_fault_engine(&backend);
    let txn = engine.begin_write_txn().unwrap();
    {
        let mut pending = txn.open_table(PENDING_DELETIONS_TABLE).unwrap();
        for object_id in 0..1024 {
            pending.insert(object_id, 7).unwrap();
        }
        txn.open_table(COUNTERS_TABLE)
            .unwrap()
            .insert("replica-removal-regression", 7)
            .unwrap();
    }
    txn.commit().unwrap();
    let read = engine.begin_read_txn().unwrap();
    assert_eq!(
        read.open_table(PENDING_DELETIONS_TABLE)
            .unwrap()
            .get(0)
            .unwrap()
            .unwrap()
            .value(),
        7
    );
    drop(read);
    let branch = backend.last_branch_read.load(Ordering::SeqCst);
    assert_ne!(
        branch, 0,
        "fixture must have a pending-deletion branch page"
    );

    let result = (|| -> MetaResult<()> {
        let txn = engine.begin_write_txn()?;
        RedbMetaEngine::update_counter_in_txn(&txn, "replica-removal-regression", |value| {
            Ok(value + 1)
        })?;
        backend.corrupt_read_at.store(branch, Ordering::SeqCst);
        RedbMetaEngine::apply_replica_aux_state_in_txn(
            &txn,
            &[MetaEvent::RemovePendingDeletion { object_id: 0 }],
        )?;
        txn.commit()
            .map_err(|error| MetaError::Storage(error.to_string()))?;
        Ok(())
    })();

    assert_eq!(backend.corrupt_read_at.load(Ordering::SeqCst), u64::MAX);
    drop(engine);
    let reopened = Database::builder().create_with_backend(backend).unwrap();
    let read = reopened.begin_read().unwrap();
    assert_eq!(
        read.open_table(COUNTERS_TABLE)
            .unwrap()
            .get("replica-removal-regression")
            .unwrap()
            .unwrap()
            .value(),
        7,
        "failed replica removal must roll back prior metadata writes"
    );
    assert_eq!(
        read.open_table(PENDING_DELETIONS_TABLE)
            .unwrap()
            .get(0)
            .unwrap()
            .unwrap()
            .value(),
        7
    );
    assert!(
        matches!(&result, Err(MetaError::Storage(message)) if message.contains("has order greater than the maximum")),
        "{result:?}"
    );
}

#[test]
fn remove_attr_cleanup_scans_propagate_row_read_errors() {
    use crate::redb_engine::{RedbRowReadScan, inject_redb_row_read_error_after};

    let ino = ROOT_INO + 8_601;
    let xattr_keys = [
        encode_xattr_key(ino, b"user.first"),
        encode_xattr_key(ino, b"user.second"),
    ];
    let scenarios = [
        (RedbRowReadScan::RemoveAttrAuxXattrs, "aux xattrs"),
        (RedbRowReadScan::RemoveAttrBaseXattrs, "base xattrs"),
        (RedbRowReadScan::RemoveAttrBaseAclRules, "base ACL rules"),
        (
            RedbRowReadScan::RemoveAttrServingAclRules,
            "serving ACL rules",
        ),
    ];

    for (scan, label) in scenarios {
        let engine = temp_engine();
        let txn = engine.begin_write_txn().unwrap();
        match scan {
            RedbRowReadScan::RemoveAttrAuxXattrs | RedbRowReadScan::RemoveAttrBaseXattrs => {
                let mut table = txn.open_table(BASE_XATTRS_TABLE).unwrap();
                for key in &xattr_keys {
                    table.insert(key.as_slice(), b"value".as_slice()).unwrap();
                }
            }
            RedbRowReadScan::RemoveAttrBaseAclRules
            | RedbRowReadScan::RemoveAttrServingAclRules => {
                let table_def = if scan == RedbRowReadScan::RemoveAttrBaseAclRules {
                    BASE_ACL_RULES_TABLE
                } else {
                    ACL_RULES_TABLE
                };
                let mut table = txn.open_table(table_def).unwrap();
                for principal in ["principal.first", "principal.second"] {
                    let key = encode_acl_rule_key(ino, principal);
                    table.insert(key.as_slice(), 1).unwrap();
                }
            }
            RedbRowReadScan::PendingDeletions => unreachable!(),
        }
        txn.commit().unwrap();

        inject_redb_row_read_error_after(scan, 1);
        let result = match scan {
            RedbRowReadScan::RemoveAttrAuxXattrs => {
                engine.apply_replica_aux_state(&[MetaEvent::RemoveAttr { ino }])
            }
            RedbRowReadScan::RemoveAttrBaseXattrs | RedbRowReadScan::RemoveAttrBaseAclRules => {
                engine.apply_replica_events_to_base(&[MetaEvent::RemoveAttr { ino }])
            }
            RedbRowReadScan::RemoveAttrServingAclRules => {
                engine.apply_replica_serving_state(&[MetaEvent::RemoveAttr { ino }])
            }
            RedbRowReadScan::PendingDeletions => unreachable!(),
        };

        assert!(
            matches!(&result, Err(MetaError::Storage(message)) if message == "injected redb row read error"),
            "{label}: {result:?}"
        );
        let read = engine.begin_read_txn().unwrap();
        match scan {
            RedbRowReadScan::RemoveAttrAuxXattrs | RedbRowReadScan::RemoveAttrBaseXattrs => {
                let table = read.open_table(BASE_XATTRS_TABLE).unwrap();
                for key in &xattr_keys {
                    assert!(table.get(key.as_slice()).unwrap().is_some(), "{label}");
                }
            }
            RedbRowReadScan::RemoveAttrBaseAclRules
            | RedbRowReadScan::RemoveAttrServingAclRules => {
                let table_def = if scan == RedbRowReadScan::RemoveAttrBaseAclRules {
                    BASE_ACL_RULES_TABLE
                } else {
                    ACL_RULES_TABLE
                };
                let table = read.open_table(table_def).unwrap();
                for principal in ["principal.first", "principal.second"] {
                    let key = encode_acl_rule_key(ino, principal);
                    assert!(table.get(key.as_slice()).unwrap().is_some(), "{label}");
                }
            }
            RedbRowReadScan::PendingDeletions => unreachable!(),
        }
    }
}

#[test]
fn pending_deletion_scan_propagates_row_read_error_after_first_row() {
    use crate::redb_engine::{RedbRowReadScan, inject_redb_row_read_error_after};

    let engine = temp_engine();
    engine.add_pending_deletions(&[(1, 10), (2, 20)]).unwrap();

    inject_redb_row_read_error_after(RedbRowReadScan::PendingDeletions, 1);
    let result = engine.get_pending_deletions_limited(10);

    assert!(
        matches!(&result, Err(MetaError::Storage(message)) if message == "injected redb row read error"),
        "{result:?}"
    );
}

#[test]
fn base_remove_attr_stops_at_first_xattr_outside_inode_prefix() {
    let engine = temp_engine();
    let ino = ROOT_INO + 8_602;
    let adjacent_ino = ino + 1;
    let removed_key = encode_xattr_key(ino, b"user.color");
    let retained_key = encode_xattr_key(adjacent_ino, b"user.color");
    let retained_acl_key = encode_acl_rule_key(adjacent_ino, "principal.adjacent");
    let txn = engine.begin_write_txn().unwrap();
    {
        let mut table = txn.open_table(BASE_XATTRS_TABLE).unwrap();
        table
            .insert(removed_key.as_slice(), b"red".as_slice())
            .unwrap();
        table
            .insert(retained_key.as_slice(), b"blue".as_slice())
            .unwrap();
    }
    txn.open_table(BASE_ACL_RULES_TABLE)
        .unwrap()
        .insert(retained_acl_key.as_slice(), 1)
        .unwrap();
    txn.commit().unwrap();

    engine
        .apply_replica_events_to_base(&[MetaEvent::RemoveAttr { ino }])
        .unwrap();

    let read = engine.begin_read_txn().unwrap();
    let table = read.open_table(BASE_XATTRS_TABLE).unwrap();
    assert!(table.get(removed_key.as_slice()).unwrap().is_none());
    assert_eq!(
        table.get(retained_key.as_slice()).unwrap().unwrap().value(),
        b"blue"
    );
    assert!(
        read.open_table(BASE_ACL_RULES_TABLE)
            .unwrap()
            .get(retained_acl_key.as_slice())
            .unwrap()
            .is_some(),
        "cleanup must stop before the adjacent inode's ACL prefix"
    );
}

#[test]
fn acl_rule_removal_error_aborts_tombstone_and_event_writes() {
    let (engine, backend, key) = acl_removal_fault_fixture(ACL_RULES_TABLE);

    let result = engine.remove_acl_rule(ROOT_INO, "principal-0000");

    assert_eq!(backend.corrupt_read_at.load(Ordering::SeqCst), u64::MAX);
    drop(engine);
    let reopened = Database::builder().create_with_backend(backend).unwrap();
    let read = reopened.begin_read().unwrap();
    assert_eq!(
        read.open_table(COUNTERS_TABLE)
            .unwrap()
            .get(NEXT_EVENT_SEQ)
            .unwrap()
            .unwrap()
            .value(),
        7
    );
    assert!(
        read.open_table(EVENT_LOG_TABLE)
            .unwrap()
            .get(7)
            .unwrap()
            .is_none()
    );
    assert!(
        read.open_table(ACL_RULE_TOMBSTONES_TABLE)
            .unwrap()
            .get(key.as_slice())
            .unwrap()
            .is_none()
    );
    assert_eq!(
        read.open_table(ACL_RULES_TABLE)
            .unwrap()
            .get(key.as_slice())
            .unwrap()
            .unwrap()
            .value(),
        AccessLevel::ReadOnly as u8
    );
    assert!(
        matches!(&result, Err(MetaError::Storage(message)) if message.contains("has order greater than the maximum")),
        "{result:?}"
    );
}

#[test]
fn acl_tombstone_removal_error_rolls_back_rule_update() {
    let (engine, backend, key) = acl_removal_fault_fixture(ACL_RULE_TOMBSTONES_TABLE);

    let result = engine.set_acl_rule(ROOT_INO, "principal-0000", AccessLevel::ReadWrite);

    assert_eq!(backend.corrupt_read_at.load(Ordering::SeqCst), u64::MAX);
    drop(engine);
    let reopened = Database::builder().create_with_backend(backend).unwrap();
    let read = reopened.begin_read().unwrap();
    assert_eq!(
        read.open_table(COUNTERS_TABLE)
            .unwrap()
            .get(NEXT_EVENT_SEQ)
            .unwrap()
            .unwrap()
            .value(),
        7
    );
    assert!(
        read.open_table(EVENT_LOG_TABLE)
            .unwrap()
            .get(7)
            .unwrap()
            .is_none()
    );
    assert!(
        read.open_table(ACL_RULE_TOMBSTONES_TABLE)
            .unwrap()
            .get(key.as_slice())
            .unwrap()
            .is_some()
    );
    assert_eq!(
        read.open_table(ACL_RULES_TABLE)
            .unwrap()
            .get(key.as_slice())
            .unwrap()
            .unwrap()
            .value(),
        AccessLevel::ReadOnly as u8
    );
    assert!(
        matches!(&result, Err(MetaError::Storage(message)) if message.contains("has order greater than the maximum")),
        "{result:?}"
    );
}

fn seed_removable_file_graph(engine: &RedbMetaEngine) -> Ino {
    // Object 41 is shared across base and overlay to verify GC ID deduplication.
    let file = engine
        .create_file(ROOT_INO, b"gc-atomicity", 1000, 1000, 0o644)
        .unwrap();
    engine
        .stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(41, 4096))
        .unwrap();
    engine
        .stage_payload_slice(file.ino, 1, &PayloadRef::new_partial(42, 4096))
        .unwrap();
    let mut base = RegularFileChunkState::default();
    for (slice_id, object_id) in [(0, 41), (1, 43)] {
        base.slices.insert(
            SliceId(slice_id),
            SliceRecord {
                slice_id: SliceId(slice_id),
                order: SliceOrder(slice_id),
                range: SliceRange::new(slice_id as u32 * 4096, (slice_id as u32 + 1) * 4096)
                    .unwrap(),
                payload: Some(PayloadRef::new_partial(object_id, 4096)),
                payload_state: PayloadRefState::Published,
            },
        );
    }
    base.refresh_fragmentation_metrics();
    let txn = engine.begin_write_txn().unwrap();
    let key = encode_regular_file_chunk_key(file.ino, ChunkId(0));
    let encoded = encode(&base).unwrap();
    txn.open_table(REGULAR_FILE_BASE_TABLE)
        .unwrap()
        .insert(key.as_slice(), encoded.as_slice())
        .unwrap();
    txn.commit().unwrap();
    file.ino
}

#[test]
fn remove_regular_file_graph_queues_all_object_ids_with_the_graph_removal() {
    let engine = temp_engine();
    let ino = seed_removable_file_graph(&engine);

    assert_eq!(
        engine.remove_regular_file_graph(ino, Some(100)).unwrap(),
        vec![41, 42, 43]
    );

    assert_eq!(
        engine.get_pending_deletions().unwrap(),
        vec![(41, 100), (42, 100), (43, 100)]
    );
    assert!(engine.get_referenced_object_ids().unwrap().is_empty());
}

#[test]
fn remove_regular_file_graph_marker_failure_rolls_back_and_retry_queues_every_object() {
    let backend = RemoveFaultBackend::default();
    let engine = removal_fault_engine(&backend);
    engine.init_root(1000, 1000).unwrap();
    let ino = seed_removable_file_graph(&engine);

    // An existing branch ensures queueing a lower object ID descends through
    // this page, where the one-shot corruption is injected during marker insert.
    let existing: Vec<_> = (10_000..11_100).map(|id| (id, 17)).collect();
    engine.add_pending_deletions(&existing).unwrap();
    let read = engine.begin_read_txn().unwrap();
    assert!(
        read.open_table(PENDING_DELETIONS_TABLE)
            .unwrap()
            .get(10_000)
            .unwrap()
            .is_some()
    );
    drop(read);
    let branch = backend.last_branch_read.load(Ordering::SeqCst);
    assert_ne!(
        branch, 0,
        "fixture must have a pending-deletions branch page"
    );

    let event_seq = engine.get_counter(NEXT_EVENT_SEQ).unwrap();
    backend.corrupt_read_at.store(branch, Ordering::SeqCst);
    let error = engine
        .remove_regular_file_graph(ino, Some(99))
        .expect_err("marker insertion failure must abort graph removal");

    assert_eq!(backend.corrupt_read_at.load(Ordering::SeqCst), u64::MAX);
    assert!(matches!(&error, MetaError::Storage(_)), "{error:?}");
    assert_eq!(
        engine.get_regular_file_overlay_object_ids(ino).unwrap(),
        vec![41, 42]
    );
    assert_eq!(
        engine.get_referenced_object_ids().unwrap(),
        [41, 42, 43].into_iter().collect()
    );
    assert_eq!(engine.get_pending_deletions().unwrap(), existing);
    assert_eq!(engine.get_counter(NEXT_EVENT_SEQ).unwrap(), event_seq);

    assert_eq!(
        engine.remove_regular_file_graph(ino, Some(99)).unwrap(),
        vec![41, 42, 43]
    );
    let mut expected_pending = existing;
    expected_pending.extend([(41, 99), (42, 99), (43, 99)]);
    expected_pending.sort_unstable();
    assert_eq!(engine.get_pending_deletions().unwrap(), expected_pending);
    assert!(engine.get_referenced_object_ids().unwrap().is_empty());
    assert!(
        engine
            .get_regular_file_overlay_object_ids(ino)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn removal_fault_corrupts_only_first_child_order_once() {
    let backend = RemoveFaultBackend::default();
    let offset = 8;
    // redb 4.3-5.0 branch: one key, two child checksums and pointers, then key data.
    let mut stored = [0; 61];
    stored[0] = BRANCH_PAGE_TYPE;
    stored[2] = 1;
    stored[56..60].copy_from_slice(&61_u32.to_le_bytes());
    stored[60] = b'a';
    backend.set_len(offset + stored.len() as u64).unwrap();
    backend.write(offset, &stored).unwrap();
    backend.corrupt_read_at.store(offset, Ordering::SeqCst);
    let mut out = [0; 61];

    backend.read(offset, &mut out).unwrap();

    let mut expected = stored;
    expected[47] = 0xF8; // High byte of child 0's page number.
    assert_eq!(out, expected);
    assert_eq!(backend.corrupt_read_at.load(Ordering::SeqCst), u64::MAX);

    backend.read(offset, &mut out).unwrap();
    assert_eq!(
        out, stored,
        "injection must be one-shot and preserve stored bytes"
    );
}

#[test]
fn removal_fault_rejects_invalid_branch_layout() {
    for bytes in [
        &[BRANCH_PAGE_TYPE, 0, 0][..],
        &[BRANCH_PAGE_TYPE, 0, 0, 0, 0, 0, 0, 0][..],
        &[BRANCH_PAGE_TYPE, 0, 0xFF, 0xFF, 0, 0, 0, 0][..],
    ] {
        let backend = RemoveFaultBackend::default();
        let offset = 8;
        backend.set_len(offset + bytes.len() as u64).unwrap();
        backend.write(offset, bytes).unwrap();
        backend.corrupt_read_at.store(offset, Ordering::SeqCst);
        let mut out = vec![0; bytes.len()];

        let BackendError::Io(error) = backend.read(offset, &mut out).unwrap_err() else {
            panic!("expected an I/O backend error for {bytes:?}");
        };

        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData, "{bytes:?}");
        assert_eq!(
            backend.corrupt_read_at.load(Ordering::SeqCst),
            offset,
            "{bytes:?}"
        );
    }
}

#[test]
fn table_removal_error_aborts_metadata_write_transaction() {
    let backend = RemoveFaultBackend::default();
    let db = Database::builder()
        .set_cache_size(0)
        .create_with_backend(backend.clone())
        .unwrap();
    let txn = db.begin_write().unwrap();
    {
        let mut symlinks = txn.open_table(SYMLINKS_TABLE).unwrap();
        // Force a branch page so removal must follow a child pointer.
        for ino in 0..1024 {
            symlinks.insert(ino, b"original-target".as_slice()).unwrap();
        }
        txn.open_table(BASE_SYMLINKS_TABLE).unwrap();
        txn.open_table(SYMLINK_TOMBSTONES_TABLE).unwrap();
        txn.open_table(COUNTERS_TABLE)
            .unwrap()
            .insert("removal-regression", 7)
            .unwrap();
    }
    txn.commit().unwrap();

    // Discover the symlink branch from an actual lookup, so the fault cannot
    // land in open_table's metadata lookup or in an unrelated table.
    // redb 4.3-5.0 lookup and removal of this first key follow the same branch.
    let read = db.begin_read().unwrap();
    assert_eq!(
        read.open_table(SYMLINKS_TABLE)
            .unwrap()
            .get(0)
            .unwrap()
            .unwrap()
            .value(),
        b"original-target"
    );
    drop(read);
    let branch = backend.last_branch_read.load(Ordering::SeqCst);
    assert_ne!(branch, 0, "fixture must have a symlink branch page");

    let result = (|| -> MetaResult<()> {
        let txn = db
            .begin_write()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        RedbMetaEngine::update_counter_in_txn(&txn, "removal-regression", |value| Ok(value + 1))?;
        backend.corrupt_read_at.store(branch, Ordering::SeqCst);
        RedbMetaEngine::remove_symlink_overlay_in_txn(&txn, 0)?;
        txn.commit()
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        Ok(())
    })();

    assert_eq!(backend.corrupt_read_at.load(Ordering::SeqCst), u64::MAX);
    // Reopen proves the earlier counter update and the deletion did not persist.
    drop(db);
    let reopened = Database::builder().create_with_backend(backend).unwrap();
    let read = reopened.begin_read().unwrap();
    assert_eq!(
        read.open_table(COUNTERS_TABLE)
            .unwrap()
            .get("removal-regression")
            .unwrap()
            .unwrap()
            .value(),
        7,
        "a failed removal must roll back prior metadata writes"
    );
    assert_eq!(
        read.open_table(SYMLINKS_TABLE)
            .unwrap()
            .get(0)
            .unwrap()
            .unwrap()
            .value(),
        b"original-target"
    );
    assert!(
        matches!(&result, Err(MetaError::Storage(message))
            if message.contains("has order greater than the maximum")),
        "{result:?}"
    );
}

#[test]
fn dentry_removal_tolerates_an_absent_reverse_index() {
    let engine = temp_engine();
    let key = encode_dentry_key(ROOT_INO, b"missing-index");
    let entry = encode(&DirEntryValue {
        ino: 999,
        kind: FileType::RegularFile,
    })
    .unwrap();
    let txn = engine.begin_write_txn().unwrap();
    txn.open_table(DENTRIES_TABLE)
        .unwrap()
        .insert(key.as_slice(), entry.as_slice())
        .unwrap();
    // Seed only the primary row; removing the missing index must be a no-op.
    for _ in 0..2 {
        RedbMetaEngine::remove_dentry_overlay_in_txn(&txn, ROOT_INO, b"missing-index").unwrap();
    }
    txn.commit().unwrap();

    assert!(matches!(
        engine.lookup(ROOT_INO, b"missing-index"),
        Err(MetaError::EntryNotFound { .. })
    ));
}

#[test]
fn table_removals_of_absent_keys_remain_idempotent() {
    let engine = temp_engine();
    let txn = engine.begin_write_txn().unwrap();
    let replica_removals = [
        MetaEvent::RemoveAttr { ino: 999 },
        MetaEvent::RemoveXattr {
            ino: 999,
            name: b"user.absent".to_vec(),
        },
        MetaEvent::RemoveAclRule {
            ino: 999,
            principal: "absent".to_string(),
        },
        MetaEvent::RemovePendingDeletion { object_id: 999 },
    ];
    for _ in 0..2 {
        RedbMetaEngine::set_remote_namespace_visibility_filter_in_txn(&txn, false).unwrap();
        RedbMetaEngine::remove_inode_overlay_in_txn(&txn, 999).unwrap();
        RedbMetaEngine::remove_inode_mirror_in_txn(&txn, 999).unwrap();
        RedbMetaEngine::remove_dentry_overlay_in_txn(&txn, ROOT_INO, b"absent").unwrap();
        RedbMetaEngine::remove_dentry_mirror_in_txn(&txn, ROOT_INO, b"absent").unwrap();
        RedbMetaEngine::remove_base_dentry_in_txn(&txn, ROOT_INO, b"absent").unwrap();
        RedbMetaEngine::remove_symlink_overlay_in_txn(&txn, 999).unwrap();
        RedbMetaEngine::remove_symlink_mirror_in_txn(&txn, 999).unwrap();
        RedbMetaEngine::remove_xattr_overlay_in_txn(&txn, 999, b"user.absent").unwrap();
        RedbMetaEngine::remove_xattr_mirror_in_txn(&txn, 999, b"user.absent").unwrap();
        RedbMetaEngine::apply_replica_aux_state_in_txn(&txn, &replica_removals).unwrap();
        RedbMetaEngine::apply_replica_events_to_base_in_txn(
            &txn,
            &replica_removals,
            &HashSet::new(),
            &HashSet::new(),
        )
        .unwrap();
        RedbMetaEngine::apply_replica_serving_state_in_txn(&txn, &replica_removals, false).unwrap();
    }
    txn.commit().unwrap();
    for _ in 0..2 {
        engine.remove_acl_rule(999, "absent").unwrap();
    }
    assert!(engine.get_attr(ROOT_INO).is_ok());
    assert!(matches!(
        engine.lookup(ROOT_INO, b"absent"),
        Err(MetaError::EntryNotFound { .. })
    ));
}

#[test]
fn ignore_rules_cache_is_local_only_and_survives_reopen() {
    use crate::MetaReplication;

    let dir = studiofs_test_support::workspace_target_tempdir("ignore-rules-cache-");
    let path = dir.path().join("test.db");
    let engine = RedbMetaEngine::open(&path).unwrap();
    engine.init_root(1000, 1000).unwrap();
    let seq_before = engine.get_counter(NEXT_EVENT_SEQ).unwrap();
    let events_before = engine
        .begin_read_txn()
        .unwrap()
        .open_table(EVENT_LOG_TABLE)
        .unwrap()
        .len()
        .unwrap();
    let _ = engine.take_invalidation_batches();
    assert_eq!(engine.load_ignore_rules_cache().unwrap(), None);

    engine.store_ignore_rules_cache(b"first").unwrap();
    engine.store_ignore_rules_cache(b"second").unwrap();

    assert_eq!(engine.get_counter(NEXT_EVENT_SEQ).unwrap(), seq_before);
    assert_eq!(
        engine
            .begin_read_txn()
            .unwrap()
            .open_table(EVENT_LOG_TABLE)
            .unwrap()
            .len()
            .unwrap(),
        events_before
    );
    assert!(engine.take_invalidation_batches().is_empty());
    drop(engine);

    let reopened = RedbMetaEngine::open(&path).unwrap();
    assert_eq!(
        reopened.load_ignore_rules_cache().unwrap().as_deref(),
        Some(b"second".as_slice())
    );
}

#[cfg(feature = "postgres")]
#[test]
fn mutation_range_tracks_only_committed_events_on_the_selected_engine() {
    let engine = temp_engine();
    let other = temp_engine();
    let start = engine
        .get_counter(crate::schema::counters::NEXT_EVENT_SEQ)
        .unwrap();
    let (_, range) = engine
        .capture_mutation_range(|local| {
            let txn = local.begin_write_txn()?;
            RedbMetaEngine::append_event_in_txn(
                &txn,
                &crate::events::MetaEvent::RemoveAttr { ino: 17 },
            )?;
            txn.abort().unwrap();
            other.create_symlink(ROOT_INO, b"other", b"/other", 0, 0)?;
            local.create_symlink(ROOT_INO, b"a", b"/a", 0, 0)?;
            local.create_symlink(ROOT_INO, b"b", b"/b", 0, 0)?;
            Ok(())
        })
        .unwrap();
    let end = engine
        .get_counter(crate::schema::counters::NEXT_EVENT_SEQ)
        .unwrap();
    assert!(end > start);
    assert_eq!(range, (start, end));
    assert_eq!(engine.capture_mutation_range(|_| Ok(())).unwrap().1, (0, 0));
}
