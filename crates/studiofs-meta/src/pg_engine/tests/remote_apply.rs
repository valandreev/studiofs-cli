use super::*;
use crate::engine::{MetaEngine, XATTR_CREATE_FLAG};
use crate::events::encode_event;
use crate::redb_engine::layout::{encode_dentry_key, encode_xattr_key};

#[test]
fn removed_xattr_stays_absent_when_earlier_self_set_replays() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    pg.set_xattr(ROOT_INO, b"user.snrub", b"keep", 0).unwrap();
    pg.set_xattr(ROOT_INO, b"user.attribute_0", b"old", 0)
        .unwrap();
    let set_end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let sets = pg.local.read_events_range(start, set_end).unwrap();
    pg.remove_xattr(ROOT_INO, b"user.attribute_0").unwrap();
    assert_eq!(pg.get_xattr(ROOT_INO, b"user.attribute_0").unwrap(), None);

    let replay = |version, events, flushed_event_seq| {
        pg.local_journal()
            .apply_replay_page_atomically(
                vec![DecodedReplayBatch {
                    batch_version: version,
                    events,
                    is_self_batch: true,
                }],
                None,
                RemoteReplayApplyContext {
                    last_seq: version - 1,
                    current_namespace_version: 0,
                    flushed_event_seq,
                    next_event_seq: pg.local.get_counter(NEXT_EVENT_SEQ).unwrap(),
                    initial_overlay: OverlayConflictSets::default(),
                },
            )
            .unwrap();
    };
    replay(1, sets, start);
    assert_eq!(
        pg.list_xattrs(ROOT_INO).unwrap(),
        vec![b"user.snrub".to_vec()]
    );
    assert_eq!(pg.get_xattr(ROOT_INO, b"user.attribute_0").unwrap(), None);
    assert_eq!(
        pg.get_xattr_size(ROOT_INO, b"user.attribute_0").unwrap(),
        None
    );

    let end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    replay(
        2,
        pg.local.read_events_range(set_end, end).unwrap(),
        set_end,
    );
    assert_eq!(
        pg.list_xattrs(ROOT_INO).unwrap(),
        vec![b"user.snrub".to_vec()]
    );
    // The acknowledged removal is in base, so its tombstone is no longer local state.
    assert!(pg.local.local_overlay_xattr_keys().unwrap().is_empty());
    pg.set_xattr(ROOT_INO, b"user.attribute_0", b"new", XATTR_CREATE_FLAG)
        .unwrap();
    assert_eq!(
        pg.get_xattr(ROOT_INO, b"user.attribute_0").unwrap(),
        Some(b"new".to_vec())
    );
}

#[test]
fn acknowledged_self_removals_retire_xattr_tombstones() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let replay = |version: i64, start, end| {
        let outcome = pg
            .local_journal()
            .apply_replay_page_atomically(
                vec![DecodedReplayBatch {
                    batch_version: version,
                    events: pg.local.read_events_range(start, end).unwrap(),
                    is_self_batch: true,
                }],
                None,
                RemoteReplayApplyContext {
                    last_seq: version - 1,
                    current_namespace_version: 0,
                    flushed_event_seq: start,
                    next_event_seq: pg.local.get_counter(NEXT_EVENT_SEQ).unwrap(),
                    initial_overlay: OverlayConflictSets::default(),
                },
            )
            .unwrap();
        assert_eq!(outcome.flushed_event_seq, Some(end));
    };
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let dir = pg
        .create_dir(ROOT_INO, b"xattr-tombstones", 0, 0, 0o755)
        .unwrap();
    let created = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    replay(1, start, created);

    pg.set_xattr(dir.ino, b"user.temp", b"v", 0).unwrap();
    pg.remove_xattr(dir.ino, b"user.temp").unwrap();
    pg.set_xattr(dir.ino, b"user.kept", b"v", 0).unwrap();
    pg.rmdir(ROOT_INO, b"xattr-tombstones").unwrap();
    pg.set_xattr(ROOT_INO, b"user.later", b"v", 0).unwrap();
    pg.remove_xattr(ROOT_INO, b"user.later").unwrap();
    let removed = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    // A later unacknowledged set/remove keeps the tombstone needed against its replay.
    pg.set_xattr(ROOT_INO, b"user.later", b"again", 0).unwrap();
    pg.remove_xattr(ROOT_INO, b"user.later").unwrap();
    assert!(!pg.local.local_overlay_xattr_keys().unwrap().is_empty());

    replay(2, created, removed);

    assert_eq!(
        pg.local.local_overlay_xattr_keys().unwrap(),
        HashSet::from([encode_xattr_key(ROOT_INO, b"user.later")])
    );
    assert_eq!(pg.get_xattr(ROOT_INO, b"user.later").unwrap(), None);
}

#[test]
fn decoded_replay_batches_reject_an_intra_page_gap() {
    let batches = vec![
        DecodedReplayBatch {
            batch_version: 6,
            events: Vec::new(),
            is_self_batch: false,
        },
        DecodedReplayBatch {
            batch_version: 8,
            events: Vec::new(),
            is_self_batch: false,
        },
    ];
    let error = RemoteApplyCoordinator::validate_decoded_batch_continuity(5, &batches, 8)
        .expect_err("intra-page replay gap must be rejected");
    assert!(matches!(
        error,
        MetaError::ReplayGap {
            local_version: 6,
            first_available_version: 8,
            target_version: 8,
        }
    ));
}

#[test]
fn aborted_replay_page_does_not_persist_state_or_cursor() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let remote_ino = ROOT_INO + 700;
    let remote_attr = InodeAttr::new_dir(remote_ino, ROOT_INO, 0, 0, 0o755);
    let batches = vec![DecodedReplayBatch {
        batch_version: 1,
        events: vec![
            MetaEvent::SetAttr {
                attr: remote_attr.clone(),
            },
            MetaEvent::AddEntry {
                parent: ROOT_INO,
                name: b"page-one".to_vec(),
                entry: DirEntryValue {
                    ino: remote_ino,
                    kind: FileType::Directory,
                },
            },
        ],
        is_self_batch: false,
    }];
    let next_event_seq = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let txn = pg.local.begin_write_txn().unwrap();
    let outcome = RemoteApplyCoordinator::new(&pg.local)
        .apply_decoded_batches_in_txn(
            &txn,
            batches,
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: next_event_seq,
                next_event_seq,
                initial_overlay: OverlayConflictSets::default(),
            },
            None,
        )
        .unwrap();
    common_local_state::write_replay_position_in_txn(&txn, &outcome).unwrap();
    txn.abort().unwrap();

    assert_eq!(pg.local.get_counter(LOCAL_PG_VERSION_COUNTER).unwrap(), 0);
    assert_eq!(
        pg.local
            .get_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER)
            .unwrap(),
        0
    );
    assert_eq!(pg.local_version.load(Ordering::SeqCst), 0);
    assert_eq!(pg.namespace_version.load(Ordering::SeqCst), 0);
    assert!(pg.local.lookup(ROOT_INO, b"page-one").is_err());
    assert!(pg.local.get_attr(remote_ino).is_err());
}

#[test]
fn failed_replay_page_does_not_persist_state_or_cursor() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let remote_ino = ROOT_INO + 703;
    let invalid_slice = SliceRecord {
        slice_id: SliceId(u64::MAX),
        order: SliceOrder(0),
        range: SliceRange::new(0, 1).unwrap(),
        payload: None,
        payload_state: PayloadRefState::LocalOnly,
    };
    let result = pg.local_journal().apply_replay_page_atomically(
        vec![DecodedReplayBatch {
            batch_version: 1,
            events: vec![
                MetaEvent::SetAttr {
                    attr: InodeAttr::new_dir(remote_ino, ROOT_INO, 0, 0, 0o755),
                },
                MetaEvent::SetRegularFileOverlaySlices {
                    ino: remote_ino,
                    chunk_slices: vec![(ChunkId(0), vec![invalid_slice])],
                },
            ],
            is_self_batch: false,
        }],
        None,
        RemoteReplayApplyContext {
            last_seq: 0,
            current_namespace_version: 0,
            flushed_event_seq: 0,
            next_event_seq: pg.local.get_counter(NEXT_EVENT_SEQ).unwrap(),
            initial_overlay: OverlayConflictSets::default(),
        },
    );

    assert!(result.is_err());
    assert_eq!(pg.local.get_counter(LOCAL_PG_VERSION_COUNTER).unwrap(), 0);
    assert_eq!(
        pg.local
            .get_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER)
            .unwrap(),
        0
    );
    assert_eq!(pg.local_version.load(Ordering::SeqCst), 0);
    assert_eq!(pg.namespace_version.load(Ordering::SeqCst), 0);
    assert!(pg.local.get_attr(remote_ino).is_err());
}

#[test]
fn cleanup_row_read_failure_rolls_back_replay_page_and_cursor() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let ino = ROOT_INO + 710;
    let attr = InodeAttr::new_dir(ino, ROOT_INO, 0, 0, 0o755);
    let context = |last_seq| RemoteReplayApplyContext {
        last_seq,
        current_namespace_version: pg.namespace_version.load(Ordering::SeqCst),
        flushed_event_seq: pg.flushed_event_seq.load(Ordering::SeqCst),
        next_event_seq: pg.local.get_counter(NEXT_EVENT_SEQ).unwrap(),
        initial_overlay: OverlayConflictSets::default(),
    };
    let mut seed = vec![MetaEvent::SetAttr { attr: attr.clone() }];
    for name in [b"user.a", b"user.b"] {
        seed.push(MetaEvent::SetXattr {
            ino,
            name: name.to_vec(),
            value: b"retained".to_vec(),
            flags: 0,
        });
    }
    pg.local_journal()
        .apply_replay_page_atomically(
            vec![DecodedReplayBatch {
                batch_version: 1,
                events: seed,
                is_self_batch: false,
            }],
            None,
            context(0),
        )
        .unwrap();
    let namespace_version = pg.namespace_version.load(Ordering::SeqCst);
    let namespace_counter = pg
        .local
        .get_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER)
        .unwrap();
    let earlier_ino = ino + 1;
    let removal = || {
        vec![DecodedReplayBatch {
            batch_version: 2,
            events: vec![
                MetaEvent::SetAttr {
                    attr: InodeAttr::new_dir(earlier_ino, ROOT_INO, 0, 0, 0o755),
                },
                MetaEvent::RemoveAttr { ino },
            ],
            is_self_batch: false,
        }]
    };

    crate::redb_engine::inject_redb_row_read_error_after(
        crate::redb_engine::RedbRowReadScan::RemoveAttrBaseXattrs,
        1,
    );
    let result = pg
        .local_journal()
        .apply_replay_page_atomically(removal(), None, context(1));

    assert!(
        matches!(result, Err(MetaError::Storage(message)) if message == "injected redb row read error")
    );
    assert_eq!(pg.local.get_counter(LOCAL_PG_VERSION_COUNTER).unwrap(), 1);
    assert_eq!(
        pg.local
            .get_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER)
            .unwrap(),
        namespace_counter
    );
    assert_eq!(pg.local_version.load(Ordering::SeqCst), 1);
    assert_eq!(
        pg.namespace_version.load(Ordering::SeqCst),
        namespace_version
    );
    assert_eq!(pg.local.get_attr(ino).unwrap(), attr);
    assert!(pg.local.get_attr(earlier_ino).is_err());
    for name in [b"user.a", b"user.b"] {
        assert_eq!(
            pg.local.get_xattr(ino, name).unwrap(),
            Some(b"retained".to_vec())
        );
    }

    pg.local_journal()
        .apply_replay_page_atomically(removal(), None, context(1))
        .unwrap();
    assert_eq!(pg.local.get_counter(LOCAL_PG_VERSION_COUNTER).unwrap(), 2);
    assert!(pg.local.get_attr(ino).is_err());
    assert!(pg.local.get_attr(earlier_ino).is_ok());
    for name in [b"user.a", b"user.b"] {
        assert_eq!(pg.local.get_xattr(ino, name).unwrap(), None);
    }
}

#[test]
fn expired_replay_page_deadline_rolls_back_without_advancing_cursor() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let ino = ROOT_INO + 704;
    let next_event_seq = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let cancelled = || false;
    let execution = RemoteReplayExecution::new(Instant::now(), &cancelled);

    let result = pg
        .local_journal()
        .apply_replay_page_atomically_with_execution(
            vec![DecodedReplayBatch {
                batch_version: 1,
                events: vec![MetaEvent::SetAttr {
                    attr: InodeAttr::new_dir(ino, ROOT_INO, 0, 0, 0o755),
                }],
                is_self_batch: false,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: next_event_seq,
                next_event_seq,
                initial_overlay: OverlayConflictSets::default(),
            },
            Some(&execution),
        );

    assert!(matches!(result, Err(MetaError::CatchUpDeadlineExceeded)));
    assert_eq!(
        common_local_state::load_persisted_local_version(&pg.local).unwrap(),
        0
    );
    assert_eq!(pg.local_version.load(Ordering::SeqCst), 0);
    assert!(pg.local.get_attr(ino).is_err());
}

#[test]
fn replay_lock_acquisition_observes_cancellation_while_lock_is_held() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    for hold_pending_state in [false, true] {
        let position_guard = (!hold_pending_state)
            .then(|| pg.local_position_lock.lock().expect("lock local position"));
        let pending_guard =
            hold_pending_state.then(|| pg.pending_state.lock().expect("lock pending state"));
        let cancelled = std::sync::atomic::AtomicBool::new(false);
        let check_count = std::sync::atomic::AtomicUsize::new(0);
        let (waiting_tx, waiting_rx) = std::sync::mpsc::channel();
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        let next_event_seq = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
        let inode = ROOT_INO + 800 + u64::from(hold_pending_state);

        std::thread::scope(|scope| {
            scope.spawn(|| {
                let cancelled_by_test = || {
                    if check_count.fetch_add(1, Ordering::SeqCst) == 1 {
                        let _ = waiting_tx.send(());
                    }
                    cancelled.load(Ordering::SeqCst)
                };
                let execution = RemoteReplayExecution::new(
                    Instant::now() + std::time::Duration::from_secs(30),
                    &cancelled_by_test,
                );
                let result = pg
                    .local_journal()
                    .apply_replay_page_atomically_with_execution(
                        vec![DecodedReplayBatch {
                            batch_version: 1,
                            events: vec![MetaEvent::SetAttr {
                                attr: InodeAttr::new_dir(inode, ROOT_INO, 0, 0, 0o755),
                            }],
                            is_self_batch: false,
                        }],
                        None,
                        RemoteReplayApplyContext {
                            last_seq: 0,
                            current_namespace_version: 0,
                            flushed_event_seq: next_event_seq,
                            next_event_seq,
                            initial_overlay: OverlayConflictSets::default(),
                        },
                        Some(&execution),
                    );
                result_tx
                    .send(matches!(result, Err(MetaError::CatchUpCancelled)))
                    .expect("report replay result");
            });

            let checked_while_waiting = waiting_rx
                .recv_timeout(std::time::Duration::from_secs(1))
                .is_ok();
            cancelled.store(true, Ordering::SeqCst);
            let result_while_locked = result_rx
                .recv_timeout(std::time::Duration::from_secs(1))
                .ok();
            drop(position_guard);
            drop(pending_guard);
            let replay_was_cancelled = match result_while_locked {
                Some(result) => result,
                None => result_rx
                    .recv_timeout(std::time::Duration::from_secs(1))
                    .expect("replay should finish after releasing the test lock"),
            };

            assert!(
                checked_while_waiting,
                "execution was not checked while waiting"
            );
            assert!(
                result_while_locked.is_some(),
                "replay waited for the held lock after cancellation"
            );
            assert!(replay_was_cancelled, "replay should report cancellation");
        });
    }
}

#[test]
fn cancellation_after_replay_position_write_aborts_before_commit() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let ino = ROOT_INO + 707;
    let shutdown = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let shutdown_in_hook = std::sync::Arc::clone(&shutdown);
    pg.set_catch_up_fault_hook(std::sync::Arc::new(move |point| {
        if matches!(point, CatchUpFaultPoint::BeforeLocalCommit { .. }) {
            shutdown_in_hook.store(true, std::sync::atomic::Ordering::Release);
        }
        Ok(())
    }));
    let cancelled = || shutdown.load(std::sync::atomic::Ordering::Acquire);
    let execution =
        RemoteReplayExecution::new(Instant::now() + Duration::from_secs(60), &cancelled);
    let next_event_seq = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();

    let result = pg
        .local_journal()
        .apply_replay_page_atomically_with_execution(
            vec![DecodedReplayBatch {
                batch_version: 1,
                events: vec![MetaEvent::SetAttr {
                    attr: InodeAttr::new_dir(ino, ROOT_INO, 0, 0, 0o755),
                }],
                is_self_batch: false,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: next_event_seq,
                next_event_seq,
                initial_overlay: OverlayConflictSets::default(),
            },
            Some(&execution),
        );

    assert!(matches!(result, Err(MetaError::CatchUpCancelled)));
    assert_eq!(
        common_local_state::load_persisted_local_version(&pg.local).unwrap(),
        0
    );
    assert_eq!(pg.local_version.load(Ordering::SeqCst), 0);
    assert!(pg.local.get_attr(ino).is_err());
}

#[test]
fn cancellation_after_serving_state_reconciliation_rolls_back_before_commit() {
    use std::cell::Cell;

    let (_dir, pg) = temp_pg_engine_for_unit();
    let ino = ROOT_INO + 706;
    let checks = Cell::new(0);
    let cancelled = || {
        checks.set(checks.get() + 1);
        checks.get() >= 3
    };
    let execution =
        RemoteReplayExecution::new(Instant::now() + Duration::from_secs(60), &cancelled);
    let next_event_seq = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let result = pg
        .local_journal()
        .apply_replay_page_atomically_with_execution(
            vec![DecodedReplayBatch {
                batch_version: 1,
                events: vec![MetaEvent::SetAttr {
                    attr: InodeAttr::new_dir(ino, ROOT_INO, 0, 0, 0o755),
                }],
                is_self_batch: false,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: next_event_seq,
                next_event_seq,
                initial_overlay: OverlayConflictSets::default(),
            },
            Some(&execution),
        );

    assert!(matches!(result, Err(MetaError::CatchUpCancelled)));
    assert_eq!(checks.get(), 3, "cancel after the reconciliation checks");
    assert_eq!(
        common_local_state::load_persisted_local_version(&pg.local).unwrap(),
        0
    );
    assert_eq!(pg.local_version.load(Ordering::Acquire), 0);
    assert!(pg.local.get_attr(ino).is_err());
}

#[test]
fn cancelled_replay_page_rolls_back_self_ack_and_reapplies_entire_page() {
    use std::cell::Cell;

    let (_dir, pg) = temp_pg_engine_for_unit();
    let flushed_before = pg.flushed_event_seq.load(Ordering::SeqCst);
    let durable_flushed_before = pg.local.get_counter(LOCAL_PG_FLUSHED_EVENT_SEQ).unwrap();
    pg.create_dir(ROOT_INO, b"self-page", 0, 0, 0o755)
        .expect("create local namespace event");
    let next_event_seq = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let local_events = pg
        .local
        .read_events_range(flushed_before, next_event_seq)
        .unwrap();
    let self_events = RemoteApplyCoordinator::project_local_batch(&local_events).events;
    let remote_ino = ROOT_INO + 705;
    let batches = || {
        vec![
            DecodedReplayBatch {
                batch_version: 1,
                events: self_events.clone(),
                is_self_batch: true,
            },
            DecodedReplayBatch {
                batch_version: 2,
                events: vec![
                    MetaEvent::SetAttr {
                        attr: InodeAttr::new_dir(remote_ino, ROOT_INO, 0, 0, 0o755),
                    },
                    MetaEvent::AddEntry {
                        parent: ROOT_INO,
                        name: b"foreign-page".to_vec(),
                        entry: DirEntryValue {
                            ino: remote_ino,
                            kind: FileType::Directory,
                        },
                    },
                ],
                is_self_batch: false,
            },
        ]
    };
    let context = || RemoteReplayApplyContext {
        last_seq: 0,
        current_namespace_version: 0,
        flushed_event_seq: flushed_before,
        next_event_seq,
        initial_overlay: pg.local_journal().local_overlay_conflicts().unwrap(),
    };
    let checked = Cell::new(false);
    // `replace` returns the old value: apply batch 1, then cancel before batch 2.
    let cancelled = || checked.replace(true);
    let execution =
        RemoteReplayExecution::new(Instant::now() + Duration::from_secs(60), &cancelled);

    let result = pg
        .local_journal()
        .apply_replay_page_atomically_with_execution(batches(), None, context(), Some(&execution));
    assert!(matches!(result, Err(MetaError::CatchUpCancelled)));
    assert_eq!(
        common_local_state::load_persisted_local_version(&pg.local).unwrap(),
        0
    );
    assert_eq!(pg.local_version.load(Ordering::SeqCst), 0);
    assert_eq!(pg.flushed_event_seq.load(Ordering::SeqCst), flushed_before);
    assert_eq!(
        pg.local.get_counter(LOCAL_PG_FLUSHED_EVENT_SEQ).unwrap(),
        durable_flushed_before
    );
    assert!(pg.local.lookup(ROOT_INO, b"foreign-page").is_err());
    assert!(pg.local.get_attr(remote_ino).is_err());

    let ready = || false;
    let retry = RemoteReplayExecution::new(Instant::now() + Duration::from_secs(60), &ready);
    let outcome = pg
        .local_journal()
        .apply_replay_page_atomically_with_execution(batches(), None, context(), Some(&retry))
        .expect("retry full page from previous cursor");
    assert_eq!(outcome.max_version, 2);
    assert_eq!(outcome.flushed_event_seq, Some(next_event_seq));
    assert_eq!(
        common_local_state::load_persisted_local_version(&pg.local).unwrap(),
        2
    );
    assert_eq!(pg.flushed_event_seq.load(Ordering::SeqCst), next_event_seq);
    assert_eq!(
        pg.local.lookup(ROOT_INO, b"foreign-page").unwrap().ino,
        remote_ino
    );
}

#[test]
fn cancelled_replay_stops_while_scanning_local_journal() {
    use std::cell::Cell;

    let (_dir, pg) = temp_pg_engine_for_unit();
    let flushed_event_seq = pg.flushed_event_seq.load(Ordering::SeqCst);
    pg.create_dir(ROOT_INO, b"self-prefix", 0, 0, 0o755)
        .expect("create acknowledged local namespace event");
    let self_prefix_end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let self_events = RemoteApplyCoordinator::project_local_batch(
        &pg.local
            .read_events_range(flushed_event_seq, self_prefix_end)
            .unwrap(),
    )
    .events;
    for index in 0..8 {
        let name = format!("pending-{index}");
        pg.create_dir(ROOT_INO, name.as_bytes(), 0, 0, 0o755)
            .expect("create pending local namespace event");
    }
    let next_event_seq = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let local_event_count = pg
        .local
        .read_events_range(flushed_event_seq, next_event_seq)
        .unwrap()
        .len();
    assert!(local_event_count > 4, "fixture has enough journal rows");

    let checks = Cell::new(0);
    let cancelled = || {
        checks.set(checks.get() + 1);
        checks.get() >= local_event_count + 3
    };
    let execution =
        RemoteReplayExecution::new(Instant::now() + Duration::from_secs(60), &cancelled);
    let result = pg
        .local_journal()
        .apply_replay_page_atomically_with_execution(
            vec![DecodedReplayBatch {
                batch_version: 1,
                events: self_events,
                is_self_batch: true,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq,
                next_event_seq,
                initial_overlay: OverlayConflictSets::default(),
            },
            Some(&execution),
        );

    assert!(matches!(result, Err(MetaError::CatchUpCancelled)));
    assert_eq!(
        checks.get(),
        local_event_count + 3,
        "cancel during the post-ack overlay scan"
    );
    assert!(
        checks.get() < local_event_count * 2,
        "do not scan the full journal twice"
    );
    assert_eq!(
        common_local_state::load_persisted_local_version(&pg.local).unwrap(),
        0
    );
    assert_eq!(pg.local_version.load(Ordering::SeqCst), 0);
}

#[test]
fn cancelled_replay_stops_while_preparing_local_overlay() {
    use std::cell::Cell;

    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.flushed_event_seq.load(Ordering::SeqCst);
    for index in 0..8 {
        let name = format!("pending-{index}");
        pg.create_dir(ROOT_INO, name.as_bytes(), 0, 0, 0o755)
            .expect("create pending local namespace event");
    }
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let event_count = pg.local.read_events_range(start, end).unwrap().len();
    assert!(event_count > 3, "fixture has enough journal rows");

    let checks = Cell::new(0);
    let cancelled = || {
        checks.set(checks.get() + 1);
        checks.get() >= 4
    };
    let execution =
        RemoteReplayExecution::new(Instant::now() + Duration::from_secs(60), &cancelled);
    let result = RemoteApplyCoordinator::overlay_conflicts_for_local_range(
        &pg.local,
        start,
        end,
        &[],
        Some(&execution),
    );

    assert!(matches!(result, Err(MetaError::CatchUpCancelled)));
    assert_eq!(checks.get(), 4, "stop at the cancellation point");
    assert!(checks.get() < event_count, "do not decode the full journal");
}

#[test]
fn empty_replay_page_returns_without_advancing_replay_state() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let outcome = pg
        .local_journal()
        .apply_replay_page_atomically(
            Vec::new(),
            None,
            RemoteReplayApplyContext {
                last_seq: 3,
                current_namespace_version: 2,
                flushed_event_seq: 1,
                next_event_seq: 1,
                initial_overlay: OverlayConflictSets::default(),
            },
        )
        .unwrap();

    assert!(!outcome.changed);
    assert_eq!(outcome.max_version, 3);
    assert_eq!(outcome.max_namespace_version, 2);
    assert_eq!(pg.local.get_counter(LOCAL_PG_VERSION_COUNTER).unwrap(), 0);
    assert_eq!(
        pg.local
            .get_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER)
            .unwrap(),
        0
    );
    assert_eq!(pg.local_version.load(Ordering::SeqCst), 0);
    assert_eq!(pg.namespace_version.load(Ordering::SeqCst), 0);
}

#[test]
fn committed_replay_pages_persist_state_and_resume_from_next_version() {
    let (dir, pg) = temp_pg_engine_for_unit();
    let first_ino = ROOT_INO + 701;
    let second_ino = ROOT_INO + 702;
    let next_event_seq = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();

    let page = |batch_version: i64, ino: Ino, name: &[u8]| {
        vec![DecodedReplayBatch {
            batch_version,
            events: vec![
                MetaEvent::SetAttr {
                    attr: InodeAttr::new_dir(ino, ROOT_INO, 0, 0, 0o755),
                },
                MetaEvent::AddEntry {
                    parent: ROOT_INO,
                    name: name.to_vec(),
                    entry: DirEntryValue {
                        ino,
                        kind: FileType::Directory,
                    },
                },
            ],
            is_self_batch: false,
        }]
    };

    let first = pg
        .local_journal()
        .apply_replay_page_atomically(
            page(1, first_ino, b"page-one"),
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: next_event_seq,
                next_event_seq,
                initial_overlay: OverlayConflictSets::default(),
            },
        )
        .unwrap();
    assert_eq!(first.max_version, 1);
    assert_eq!(pg.local.get_counter(LOCAL_PG_VERSION_COUNTER).unwrap(), 1);
    assert_eq!(
        pg.local
            .get_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER)
            .unwrap(),
        first.max_namespace_version as u64
    );
    assert_eq!(pg.local_version.load(Ordering::SeqCst), first.max_version);
    assert_eq!(
        pg.namespace_version.load(Ordering::SeqCst),
        first.max_namespace_version
    );
    assert_eq!(
        pg.local.lookup(ROOT_INO, b"page-one").unwrap().ino,
        first_ino
    );

    let persisted_version = common_local_state::load_persisted_local_version(&pg.local).unwrap();
    assert_eq!(persisted_version, 1);

    let txn = pg.local.begin_write_txn().unwrap();
    let failed_page = RemoteApplyCoordinator::new(&pg.local)
        .apply_decoded_batches_in_txn(
            &txn,
            page(2, second_ino, b"page-two"),
            None,
            RemoteReplayApplyContext {
                last_seq: persisted_version,
                current_namespace_version: 1,
                flushed_event_seq: pg.flushed_event_seq.load(Ordering::SeqCst),
                next_event_seq: pg.local.get_counter(NEXT_EVENT_SEQ).unwrap(),
                initial_overlay: OverlayConflictSets::default(),
            },
            None,
        )
        .unwrap();
    common_local_state::write_replay_position_in_txn(&txn, &failed_page).unwrap();
    txn.abort().unwrap();
    assert_eq!(pg.local.get_counter(LOCAL_PG_VERSION_COUNTER).unwrap(), 1);
    assert_eq!(pg.local_version.load(Ordering::SeqCst), first.max_version);
    assert_eq!(
        pg.namespace_version.load(Ordering::SeqCst),
        first.max_namespace_version
    );
    assert!(pg.local.lookup(ROOT_INO, b"page-two").is_err());

    let second = pg
        .local_journal()
        .apply_replay_page_atomically(
            page(2, second_ino, b"page-two"),
            None,
            RemoteReplayApplyContext {
                last_seq: persisted_version,
                current_namespace_version: 1,
                flushed_event_seq: pg.flushed_event_seq.load(Ordering::SeqCst),
                next_event_seq: pg.local.get_counter(NEXT_EVENT_SEQ).unwrap(),
                initial_overlay: OverlayConflictSets::default(),
            },
        )
        .unwrap();
    assert_eq!(second.max_version, 2);
    assert_eq!(pg.local.get_counter(LOCAL_PG_VERSION_COUNTER).unwrap(), 2);
    assert_eq!(
        pg.local
            .get_counter(LOCAL_PG_NAMESPACE_VERSION_COUNTER)
            .unwrap(),
        second.max_namespace_version as u64
    );
    assert_eq!(pg.local_version.load(Ordering::SeqCst), second.max_version);
    assert_eq!(
        pg.namespace_version.load(Ordering::SeqCst),
        second.max_namespace_version
    );
    assert_eq!(
        pg.local.lookup(ROOT_INO, b"page-two").unwrap().ino,
        second_ino
    );

    drop(pg);
    let reopened = RedbMetaEngine::open(dir.path().join("meta.redb")).unwrap();
    assert_eq!(reopened.get_counter(LOCAL_PG_VERSION_COUNTER).unwrap(), 2);
    assert_eq!(
        reopened.lookup(ROOT_INO, b"page-one").unwrap().ino,
        first_ino
    );
    assert_eq!(
        reopened.lookup(ROOT_INO, b"page-two").unwrap().ino,
        second_ino
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_remote_rename_overwrite_converges_to_source_inode() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required for this ignored test");

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-rename-overwrite");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let src = create_published_small_file(&a, ROOT_INO, b"src.txt", 50_304);
    let dst = create_published_small_file(&a, ROOT_INO, b"dst.txt", 50_305);
    a.flush_metadata().expect("flush seed files");

    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"src.txt",
        Duration::from_secs(10)
    ));
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"dst.txt",
        Duration::from_secs(10)
    ));

    a.rename(ROOT_INO, b"src.txt", ROOT_INO, b"dst.txt")
        .expect("rename overwrite on a");
    a.flush_metadata().expect("flush rename overwrite");

    assert!(wait_until(Duration::from_secs(10), || {
        let _ = b.sync_metadata();
        b.lookup(ROOT_INO, b"src.txt").is_err()
            && b.lookup(ROOT_INO, b"dst.txt")
                .map(|entry| entry.ino == src.ino)
                .unwrap_or(false)
    }));

    let on_b = b.lookup(ROOT_INO, b"dst.txt").expect("lookup dst on b");
    assert_eq!(on_b.ino, src.ino);
    assert_ne!(on_b.ino, dst.ino);
    assert!(b.lookup(ROOT_INO, b"src.txt").is_err());
    assert!(
        b.get_attr(dst.ino).is_err(),
        "overwritten inode should be removed"
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_retained_rename_over_unpublished_draft_leaves_no_peer_inode() {
    let dsn = pg_dsn().expect("STUDIOFS_TEST_PG_DSN is required for this ignored test");

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-rename-retained-draft");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let src = create_published_small_file(&a, ROOT_INO, b"src.txt", 50_306);
    let draft = a
        .create_file(ROOT_INO, b"draft.txt", 0, 0, 0o644)
        .expect("create unpublished draft on a");
    a.flush_metadata().expect("flush seed files");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"src.txt",
        Duration::from_secs(10)
    ));

    // VFS retains the displaced inode while handles may still be open.
    a.rename_atomic(ROOT_INO, b"src.txt", ROOT_INO, b"draft.txt", true, true)
        .expect("retained rename over draft on a");
    a.flush_metadata().expect("flush rename");

    assert!(wait_until(Duration::from_secs(10), || {
        let _ = b.sync_metadata();
        b.lookup(ROOT_INO, b"draft.txt")
            .map(|entry| entry.ino == src.ino)
            .unwrap_or(false)
    }));
    assert!(
        b.get_attr(draft.ino).is_err(),
        "peer must not keep an unnamed inode for a never-published draft"
    );
    assert_eq!(
        a.get_attr(draft.ino).expect("writer retains draft").nlink,
        0
    );
}

#[test]
fn remote_apply_coordinator_does_not_capture_pg_engine_state() {
    let source = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("src")
            .join("shared_metadata")
            .join("replication")
            .join("remote_apply.rs"),
    )
    .expect("read remote_apply source");
    let code_without_line_comments = source
        .lines()
        .map(|line| line.split_once("//").map_or(line, |(code, _)| code))
        .collect::<Vec<_>>()
        .join("\n");

    assert!(
        !code_without_line_comments.contains("PgMetaEngine")
            && !code_without_line_comments.contains("engine: &")
            && !code_without_line_comments.contains("self.engine"),
        "RemoteApplyCoordinator must not retain or reach through broad PgMetaEngine state"
    );
}

#[test]
fn project_remote_events_filters_unpublished_overlay_slices() {
    let events = vec![
        MetaEvent::SetRegularFileOverlaySlices {
            ino: 42,
            chunk_slices: vec![(
                ChunkId(0),
                vec![SliceRecord {
                    slice_id: SliceId(0),
                    order: SliceOrder(0),
                    range: SliceRange::new(0, 4096).unwrap(),
                    payload: Some(PayloadRef::new_partial(9001, 4096)),
                    payload_state: PayloadRefState::LocalOnly,
                }],
            )],
        },
        MetaEvent::RemoveRegularFileGraph { ino: 42 },
        MetaEvent::PublishRegularFileBaseSlices {
            ino: 42,
            chunk_slices: vec![(
                ChunkId(0),
                vec![SliceRecord {
                    slice_id: SliceId(1),
                    order: SliceOrder(0),
                    range: SliceRange::new(0, 4096).unwrap(),
                    payload: Some(PayloadRef::new_partial(9002, 4096)),
                    payload_state: PayloadRefState::Published,
                }],
            )],
        },
    ];

    let projected = RemoteApplyCoordinator::project_remote_events(&events);
    assert_eq!(projected.len(), 1);
    assert!(matches!(
        projected.first(),
        Some(MetaEvent::PublishRegularFileBaseSlices { ino: 42, .. })
    ));
}

#[test]
fn project_local_batch_hides_uncommitted_regular_file_namespace() {
    let mut draft = InodeAttr::new_file(ROOT_INO + 10, ROOT_INO, 0, 0, 0o644);
    draft.size = 4096;
    draft.content_epoch = 1;
    draft.committed_size = 0;
    draft.committed_content_epoch = 0;
    draft.upload_state = UploadState::Uploading;

    let projected = RemoteApplyCoordinator::project_local_batch(&[
        MetaEvent::SetAttr {
            attr: draft.clone(),
        },
        MetaEvent::AddEntry {
            parent: ROOT_INO,
            name: b"draft.bin".to_vec(),
            entry: DirEntryValue {
                ino: draft.ino,
                kind: FileType::RegularFile,
            },
        },
        MetaEvent::SetRegularFileOverlaySlices {
            ino: draft.ino,
            chunk_slices: vec![(
                ChunkId(0),
                vec![SliceRecord {
                    slice_id: SliceId(1),
                    order: SliceOrder(0),
                    range: SliceRange::new(0, 4096).unwrap(),
                    payload: Some(PayloadRef::new_partial(9001, 4096)),
                    payload_state: PayloadRefState::LocalOnly,
                }],
            )],
        },
    ]);

    assert!(
        !projected.events.iter().any(
            |event| matches!(event, MetaEvent::AddEntry { entry, .. } if entry.ino == draft.ino)
                || matches!(event, MetaEvent::SetRegularFileOverlaySlices { ino, .. } if *ino == draft.ino)
        ),
        "local draft namespace and payload state must not be projected to PG"
    );
    assert!(
        projected.events.is_empty(),
        "an unpublished regular file must not leave PG metadata work"
    );
}

#[test]
fn project_local_batch_keeps_updating_published_file_visible() {
    let mut updating = InodeAttr::new_file(ROOT_INO + 12, ROOT_INO, 0, 0, 0o644);
    updating.size = 8192;
    updating.committed_size = 4096;
    updating.content_epoch = 2;
    updating.committed_content_epoch = 1;
    updating.upload_state = UploadState::Updating;

    let projected = RemoteApplyCoordinator::project_local_batch(&[
        MetaEvent::SetAttr {
            attr: updating.clone(),
        },
        MetaEvent::SetRegularFileOverlaySlices {
            ino: updating.ino,
            chunk_slices: vec![(
                ChunkId(0),
                vec![SliceRecord {
                    slice_id: SliceId(1),
                    order: SliceOrder(0),
                    range: SliceRange::new(0, 4096).unwrap(),
                    payload: Some(PayloadRef::new_partial(9005, 4096)),
                    payload_state: PayloadRefState::LocalOnly,
                }],
            )],
        },
    ]);

    assert!(
        projected.events.iter().any(|event| {
            matches!(event, MetaEvent::SetAttr { attr }
                if attr.ino == updating.ino
                    && attr.upload_state == UploadState::Updating
                    && attr.size == updating.committed_size)
        }),
        "an update to an already published file must expose its committed version"
    );
}

#[test]
fn project_local_batch_hides_uncommitted_regular_file_namespace_from_local_log() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let draft = pg
        .create_file(ROOT_INO, b"log-draft.bin", 0, 0, 0o644)
        .expect("create draft");
    set_file_state(&pg, draft.ino, 4096, 1);
    pg.stage_payload_slice(draft.ino, 0, &PayloadRef::new_partial(9003, 4096))
        .expect("stage local-only payload");
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let start = pg.flushed_event_seq.load(Ordering::SeqCst);
    let events = pg.local.read_events_range(start, end).expect("read events");
    let projected = RemoteApplyCoordinator::project_local_batch(&events);

    assert!(
        !projected.events.iter().any(
            |event| matches!(event, MetaEvent::AddEntry { entry, .. } if entry.ino == draft.ino)
        ),
        "local event log projection must hide the draft dentry"
    );

    assert!(
        pg.local_journal().claim_pending_batch(true).is_none(),
        "an unpublished draft must not schedule a PG batch"
    );
}

#[test]
fn project_local_batch_keeps_delete_before_publish_out_of_pg() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.flushed_event_seq.load(Ordering::SeqCst);
    let draft = pg
        .create_file(ROOT_INO, b"deleted-draft.bin", 0, 0, 0o644)
        .expect("create draft");
    set_file_state(&pg, draft.ino, 4096, 1);
    pg.stage_payload_slice(draft.ino, 0, &PayloadRef::new_partial(9004, 4096))
        .expect("stage local-only payload");
    pg.unlink(ROOT_INO, b"deleted-draft.bin")
        .expect("unlink unpublished draft");

    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let events = pg.local.read_events_range(start, end).expect("read events");
    let projected = RemoteApplyCoordinator::project_local_batch(&events);

    assert_eq!(
        projected.visible_ops, 0,
        "a file deleted before its first publish must not leave PG metadata work: {:?}",
        projected.events
    );
    assert_eq!(
        pg.replication_backlog().total_ops(),
        0,
        "canceled unpublished files must not remain in the PG backlog"
    );
    assert_eq!(
        pg.flushed_event_seq.load(Ordering::SeqCst),
        end,
        "canceled unpublished events must be retired from the local log"
    );
}

#[test]
fn project_local_batch_keeps_empty_deleted_draft_out_of_pg() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.flushed_event_seq.load(Ordering::SeqCst);
    pg.create_file(ROOT_INO, b"deleted-empty-draft.bin", 0, 0, 0o644)
        .expect("create empty draft");
    pg.unlink(ROOT_INO, b"deleted-empty-draft.bin")
        .expect("unlink empty draft");

    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let events = pg.local.read_events_range(start, end).expect("read events");
    let projected = RemoteApplyCoordinator::project_local_batch(&events);

    assert_eq!(
        projected.visible_ops, 0,
        "an empty file deleted before its first publish must not leave PG metadata work: {:?}",
        projected.events
    );
    assert_eq!(
        pg.replication_backlog().total_ops(),
        0,
        "canceled empty drafts must not remain in the PG backlog"
    );
    assert_eq!(
        pg.flushed_event_seq.load(Ordering::SeqCst),
        end,
        "canceled empty-draft events must be retired from the local log"
    );
}

#[test]
fn project_local_batch_hides_brand_new_empty_regular_file_namespace() {
    let draft = InodeAttr::new_file(ROOT_INO + 11, ROOT_INO, 0, 0, 0o644);

    let projected = RemoteApplyCoordinator::project_local_batch(&[
        MetaEvent::SetAttr {
            attr: draft.clone(),
        },
        MetaEvent::AddEntry {
            parent: ROOT_INO,
            name: b"empty-draft.bin".to_vec(),
            entry: DirEntryValue {
                ino: draft.ino,
                kind: FileType::RegularFile,
            },
        },
    ]);

    assert!(
        !projected.events.iter().any(
            |event| matches!(event, MetaEvent::AddEntry { entry, .. } if entry.ino == draft.ino)
        ),
        "brand-new empty local files are not remote-visible until they publish data"
    );
}

#[test]
fn project_local_batch_exposes_empty_file_published_after_rewrite_in_draft_window() {
    // Sequential benchmark restart: create, write, truncate to 0, then publish the empty epoch in one window.
    let draft = InodeAttr::new_file(ROOT_INO + 12, ROOT_INO, 0, 0, 0o644);
    let mut rewriting = draft.clone();
    rewriting.content_epoch = 2;
    rewriting.upload_state = UploadState::Uploading;
    let mut published = rewriting.clone();
    published.committed_content_epoch = 2;
    published.upload_state = UploadState::Ready;
    let add_entry = MetaEvent::AddEntry {
        parent: ROOT_INO,
        name: b"disk-test.dat".to_vec(),
        entry: DirEntryValue {
            ino: draft.ino,
            kind: FileType::RegularFile,
        },
    };

    let projected = RemoteApplyCoordinator::project_local_batch(&[
        MetaEvent::SetAttr { attr: draft },
        add_entry.clone(),
        MetaEvent::SetAttr { attr: rewriting },
        add_entry.clone(),
        MetaEvent::PublishRegularFileBaseSlices {
            ino: published.ino,
            chunk_slices: vec![(ChunkId(0), Vec::new())],
        },
        MetaEvent::SetAttr {
            attr: published.clone(),
        },
    ]);

    assert!(
        projected.events.contains(&add_entry),
        "a published empty rewrite must carry its namespace binding to PG: {:?}",
        projected.events
    );
    assert!(
        projected
            .events
            .contains(&MetaEvent::SetAttr { attr: published }),
        "a published empty rewrite must expose its committed attr: {:?}",
        projected.events
    );
}

#[test]
fn remote_snapshot_hides_uncommitted_regular_file_namespace() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let draft = pg
        .create_file(ROOT_INO, b"snapshot-draft.bin", 0, 0, 0o644)
        .expect("create draft");
    set_file_state(&pg, draft.ino, 4096, 1);
    pg.stage_payload_slice(draft.ino, 0, &PayloadRef::new_partial(9002, 4096))
        .expect("stage local-only payload");

    let snapshot = pg
        .local
        .export_remote_snapshot()
        .expect("export remote snapshot");

    assert!(
        !snapshot.inodes.iter().any(|(ino, _)| *ino == draft.ino),
        "remote snapshot must hide the uncommitted regular-file inode"
    );
    assert!(
        !snapshot.dentries.iter().any(|(_, raw)| {
            postcard::from_bytes::<DirEntryValue>(raw)
                .map(|entry| entry.ino == draft.ino)
                .unwrap_or(false)
        }),
        "remote snapshot must hide dentries pointing at the uncommitted inode"
    );
}

#[test]
fn remote_snapshot_hides_brand_new_empty_regular_file_namespace() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let draft = pg
        .create_file(ROOT_INO, b"snapshot-empty-draft.bin", 0, 0, 0o644)
        .expect("create empty draft");

    let snapshot = pg
        .local
        .export_remote_snapshot()
        .expect("export remote snapshot");

    assert!(
        !snapshot.inodes.iter().any(|(ino, _)| *ino == draft.ino),
        "remote snapshot must hide a brand-new empty local file"
    );
    assert!(
        !snapshot.dentries.iter().any(|(_, raw)| {
            postcard::from_bytes::<DirEntryValue>(raw)
                .map(|entry| entry.ino == draft.ino)
                .unwrap_or(false)
        }),
        "remote snapshot must hide dentries pointing at a brand-new empty local file"
    );
}

#[test]
fn project_local_batch_publishes_explicit_empty_regular_file_namespace() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let (_remote_dir, remote) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("start seq");
    let file = pg
        .create_file(ROOT_INO, b"published-empty.bin", 0, 0, 0o644)
        .expect("create empty file");
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 0)
            .expect("publish empty file"),
        "empty file publish should succeed"
    );
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("end seq");

    let events = pg
        .local
        .read_events_range(start, end)
        .expect("read empty publish events");
    let projected = RemoteApplyCoordinator::project_local_batch(&events);

    assert!(
        projected.events.iter().any(
            |event| matches!(event, MetaEvent::AddEntry { entry, .. } if entry.ino == file.ino)
        ),
        "explicit empty-file publish must make the dentry remote-visible"
    );
    assert!(
        projected.events.iter().any(
            |event| matches!(event, MetaEvent::SetAttr { attr } if attr.ino == file.ino
                && attr.size == 0
                && attr.committed_size == 0
                && attr.content_epoch == 1
                && attr.committed_content_epoch == 1)
        ),
        "explicit empty-file publish must advance the committed generation"
    );

    apply_foreign_batch(
        &remote,
        &projected.events,
        &OverlayConflictSets::default(),
        &std::collections::HashSet::new(),
    )
    .expect("apply empty publish to remote peer");
    let remote_entry = remote
        .lookup(ROOT_INO, b"published-empty.bin")
        .expect("remote peer should see published empty file");
    assert_eq!(remote_entry.ino, file.ino);
    let remote_attr = remote
        .get_attr(file.ino)
        .expect("remote peer should have published empty attr");
    assert_eq!(remote_attr.size, 0);
    assert_eq!(remote_attr.committed_size, 0);
    assert_eq!(remote_attr.content_epoch, 1);
    assert_eq!(remote_attr.committed_content_epoch, 1);
}

#[test]
fn self_batch_local_only_events_skip_visibility_tree() {
    use crate::pg_engine::remote_apply::LOCAL_PROJECTION_TREE_WORK;
    let visible = MetaEvent::RemoveEntry {
        parent: ROOT_INO,
        name: b"visible".to_vec(),
    };
    let mut local = vec![visible.clone()];
    local.extend((0..64).map(|object_id| MetaEvent::RemovePendingDeletion { object_id }));
    let remote = [visible, MetaEvent::RemoveAttr { ino: ROOT_INO }];
    LOCAL_PROJECTION_TREE_WORK.with(|work| work.set(0));
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(&local, &remote, None).unwrap(),
        None
    );
    assert_eq!(LOCAL_PROJECTION_TREE_WORK.with(std::cell::Cell::get), 1);
}

#[test]
fn publication_local_only_events_skip_contextual_visibility() {
    use crate::pg_engine::remote_apply::LOCAL_PROJECTION_WORK;
    let events = (0..64)
        .map(|object_id| MetaEvent::RemovePendingDeletion { object_id })
        .collect::<Vec<_>>();
    LOCAL_PROJECTION_WORK.with(|work| work.set(0));
    let batch = RemoteApplyCoordinator::project_local_batch(&events);
    assert!(batch.events.is_empty());
    assert!(!batch.needs_local_replay);
    assert_eq!(
        LOCAL_PROJECTION_WORK.with(std::cell::Cell::get),
        events.len()
    );
}

#[test]
fn self_batch_nonregular_attr_retains_late_inode_context_dependency() {
    let ino = ROOT_INO + 10;
    let echo = MetaEvent::RemoveEntry {
        parent: ROOT_INO,
        name: b"echo".to_vec(),
    };
    let local = [
        MetaEvent::SetAttr {
            attr: InodeAttr::new_dir(ino, ROOT_INO, 0, 0, 0o755),
        },
        MetaEvent::SetRegularFileOverlaySlices {
            ino,
            chunk_slices: fixture_payload_slices(
                0,
                Some(&PayloadRef::new_partial(1, 8)),
                PayloadRefState::LocalOnly,
            )
            .unwrap(),
        },
        echo.clone(),
    ];
    assert_eq!(
        RemoteApplyCoordinator::project_local_batch(&local).events,
        vec![echo.clone()]
    );
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(&local, &[echo], None).unwrap(),
        Some(3)
    );
}

#[test]
fn self_ack_after_restart_skips_only_a_retired_terminal_receipt_record() {
    use crate::trash::{RETAINED_RECEIPT_XATTR, RetainedEntry, RetainedEntryState};
    let receipt = ROOT_INO + 20;
    let record = |state, revision| MetaEvent::SetXattr {
        ino: receipt,
        name: RETAINED_RECEIPT_XATTR.to_vec(),
        value: serde_json::to_vec(&RetainedEntry {
            version: 1,
            revision,
            receipt,
            inode: ROOT_INO + 21,
            original_parent: ROOT_INO,
            original_name: b"source".to_vec(),
            deleted_at_unix_secs: 1,
            state,
        })
        .unwrap(),
        flags: 0,
    };
    let rename = MetaEvent::RemoveEntry {
        parent: ROOT_INO,
        name: b"restored".to_vec(),
    };
    let losing = record(
        RetainedEntryState::Restored {
            parent: ROOT_INO,
            name: b"restored".to_vec(),
        },
        1,
    );
    let winner = record(
        RetainedEntryState::PurgeRequested {
            reason: crate::trash::RetainedPurgeReason::User,
        },
        1,
    );
    let dir = studiofs_test_support::workspace_target_tempdir("self-ack-lost-receipt-");
    let engine = RedbMetaEngine::open(dir.path().join("meta.redb")).unwrap();
    let lost = |local: &[MetaEvent]| {
        let txn = engine.begin_write_txn().unwrap();
        crate::pg_engine::retained::lost_terminal_records_in_txn(&txn, local).unwrap()
    };
    // No shared outcome in base yet: an unclassified or rejected loser is unproven.
    assert!(lost(&[losing.clone(), rename.clone()]).is_empty());
    // The winner was replayed into base before this self batch.
    engine
        .apply_replica_events_to_base(std::slice::from_ref(&winner))
        .unwrap();
    let local = [losing.clone(), rename.clone()];
    let proven = lost(&local);
    assert_eq!(proven, std::collections::BTreeSet::from([0]));
    // The published remainder omitted the retired loser; after a restart the
    // in-memory retirement is gone, so only the base proof passes the loser.
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix_omitting(
            &local,
            std::slice::from_ref(&rename),
            &proven,
            None
        )
        .unwrap(),
        Some(2)
    );
    // A record equal to the shared winner is the winner, never omissible.
    assert!(lost(&[winner, rename.clone()]).is_empty());
    // A loser at the end of the prefix stays pending past the match.
    let at_end = [rename.clone(), losing.clone()];
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix_omitting(
            &at_end,
            std::slice::from_ref(&rename),
            &lost(&at_end),
            None
        )
        .unwrap(),
        Some(1)
    );
    // A published terminal record is still consumed in order.
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(
            &[losing.clone(), rename.clone()],
            &[losing, rename.clone()],
            None
        )
        .unwrap(),
        Some(2)
    );
    // Admission is never terminal, so its omission is a real mismatch.
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(
            &[record(RetainedEntryState::Retained, 0), rename.clone()],
            &[rename],
            None
        )
        .unwrap(),
        None
    );
}

#[test]
fn self_ack_after_restart_keeps_an_unproven_terminal_receipt_record() {
    use crate::trash::{RETAINED_RECEIPT_XATTR, RetainedEntry, RetainedEntryState};
    let receipt = ROOT_INO + 20;
    let losing = MetaEvent::SetXattr {
        ino: receipt,
        name: RETAINED_RECEIPT_XATTR.to_vec(),
        value: serde_json::to_vec(&RetainedEntry {
            version: 1,
            revision: 1,
            receipt,
            inode: ROOT_INO + 21,
            original_parent: ROOT_INO,
            original_name: b"source".to_vec(),
            deleted_at_unix_secs: 1,
            state: RetainedEntryState::PurgeRequested {
                reason: crate::trash::RetainedPurgeReason::User,
            },
        })
        .unwrap(),
        flags: 0,
    };
    let rename = MetaEvent::RemoveEntry {
        parent: ROOT_INO,
        name: b"restored".to_vec(),
    };
    // A rejected (oversized) or unclassified terminal record has no durable
    // proof that it lost, so a restart must not let the cursor pass it.
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(
            &[losing.clone(), rename.clone()],
            std::slice::from_ref(&rename),
            None
        )
        .unwrap(),
        None
    );
    // At the end of the prefix the record stays pending past the match.
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(
            &[rename.clone(), losing],
            std::slice::from_ref(&rename),
            None
        )
        .unwrap(),
        Some(1)
    );
}

#[test]
fn publication_projection_computes_inode_context_once() {
    use crate::pg_engine::remote_apply::LOCAL_PROJECTION_WORK;
    let events = vec![
        MetaEvent::RemoveEntry {
            parent: ROOT_INO,
            name: b"removed".to_vec()
        };
        64
    ];
    LOCAL_PROJECTION_WORK.with(|work| work.set(0));
    let mut sources = Vec::new();
    let batch =
        RemoteApplyCoordinator::project_local_batch_with_event_sources(&events, &mut sources);
    assert_eq!(batch.events, events);
    assert_eq!(sources, (0..events.len()).collect::<Vec<_>>());
    assert!(!batch.needs_local_replay);
    // One context scan, one visibility scan, and one projection per event.
    assert_eq!(
        LOCAL_PROJECTION_WORK.with(std::cell::Cell::get),
        3 * events.len()
    );
}

#[test]
fn self_batch_local_only_events_skip_contextual_visibility() {
    use crate::pg_engine::remote_apply::LOCAL_PROJECTION_WORK;
    let events = (0..64)
        .map(|object_id| MetaEvent::RemovePendingDeletion { object_id })
        .collect::<Vec<_>>();
    LOCAL_PROJECTION_WORK.with(|work| work.set(0));
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(
            &events,
            &[MetaEvent::RemoveAttr { ino: ROOT_INO }],
            None
        )
        .unwrap(),
        None
    );
    // Context observation is necessary; contextual visibility is not.
    assert_eq!(
        LOCAL_PROJECTION_WORK.with(std::cell::Cell::get),
        events.len()
    );
}

#[test]
fn self_batch_publish_reveals_all_hardlink_dentries() {
    let ino = ROOT_INO + 10;
    let mut attr = InodeAttr::new_file(ino, ROOT_INO, 0, 0, 0o644);
    attr.size = 8;
    attr.content_epoch = 1;
    attr.upload_state = UploadState::Uploading;
    let first = MetaEvent::AddEntry {
        parent: ROOT_INO,
        name: b"first".to_vec(),
        entry: DirEntryValue {
            ino,
            kind: FileType::RegularFile,
        },
    };
    let second = MetaEvent::AddEntry {
        parent: ROOT_INO + 1,
        name: b"second".to_vec(),
        entry: DirEntryValue {
            ino,
            kind: FileType::RegularFile,
        },
    };
    let publish = MetaEvent::PublishRegularFileBaseSlices {
        ino,
        chunk_slices: Vec::new(),
    };
    let mut normalized = attr.clone();
    normalized.size = normalized.committed_size;
    let local = [
        MetaEvent::SetAttr { attr },
        first.clone(),
        second.clone(),
        publish.clone(),
    ];
    let remote = [
        MetaEvent::SetAttr { attr: normalized },
        first,
        second,
        publish,
    ];
    assert!(
        RemoteApplyCoordinator::project_local_batch(&local[..3])
            .events
            .is_empty()
    );
    assert_eq!(
        RemoteApplyCoordinator::project_local_batch(&local).events,
        remote
    );
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(&local, &remote, None).unwrap(),
        Some(4)
    );
    // A single-link echo must not retire a prefix containing both links.
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(&local, &remote[..2], None).unwrap(),
        None
    );
}

#[test]
fn self_batch_visibility_does_not_normalize_attrs() {
    use crate::pg_engine::remote_apply::LOCAL_PROJECTION_OWNED;
    let mut attr = InodeAttr::new_file(ROOT_INO + 10, ROOT_INO, 0, 0, 0o644);
    attr.size = 8;
    attr.committed_size = 4;
    attr.content_epoch = 1;
    attr.committed_content_epoch = 1;
    let local = vec![MetaEvent::SetAttr { attr }; 64];
    let remote = [MetaEvent::RemoveAttr { ino: ROOT_INO }];
    LOCAL_PROJECTION_OWNED.with(|copies| copies.set(0));
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(&local, &remote, None).unwrap(),
        None
    );
    // Only the first prefix has the batch's cardinality and needs normalization.
    assert_eq!(LOCAL_PROJECTION_OWNED.with(std::cell::Cell::get), 1);
}

#[test]
fn self_batch_matching_borrows_already_normalized_attrs() {
    use crate::pg_engine::remote_apply::LOCAL_PROJECTION_OWNED;
    let mut attr = InodeAttr::new_file(ROOT_INO + 10, ROOT_INO, 0, 0, 0o644);
    attr.size = 4;
    attr.committed_size = 4;
    attr.content_epoch = 1;
    attr.committed_content_epoch = 1;
    let event = MetaEvent::SetAttr { attr };
    LOCAL_PROJECTION_OWNED.with(|copies| copies.set(0));
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(
            std::slice::from_ref(&event),
            std::slice::from_ref(&event),
            None
        )
        .unwrap(),
        Some(1)
    );
    assert_eq!(LOCAL_PROJECTION_OWNED.with(std::cell::Cell::get), 0);
}

#[test]
fn self_batch_context_transition_checks_current_event_once() {
    use crate::pg_engine::remote_apply::LOCAL_PROJECTION_WORK;
    let mut local = (0..64)
        .map(|index| {
            let mut attr = InodeAttr::new_file(ROOT_INO + 10 + index, ROOT_INO, 0, 0, 0o644);
            attr.size = 8;
            attr.content_epoch = 1;
            attr.upload_state = UploadState::Uploading;
            MetaEvent::SetAttr { attr }
        })
        .collect::<Vec<_>>();
    let echo = MetaEvent::RemoveEntry {
        parent: ROOT_INO,
        name: b"echo".to_vec(),
    };
    local.push(echo.clone());
    LOCAL_PROJECTION_WORK.with(|work| work.set(0));
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(&local, &[echo], None).unwrap(),
        Some(local.len())
    );
    // One observation and visibility check per input, plus projection/comparison.
    assert!(LOCAL_PROJECTION_WORK.with(std::cell::Cell::get) <= 2 * local.len() + 2);
}

#[test]
fn self_batch_late_context_revisits_earlier_remove_attr() {
    let ino = ROOT_INO + 10;
    let mut attr = InodeAttr::new_file(ino, ROOT_INO, 0, 0, 0o644);
    attr.size = 8;
    attr.content_epoch = 1;
    attr.upload_state = UploadState::Uploading;
    let echo = MetaEvent::RemoveEntry {
        parent: ROOT_INO,
        name: b"echo".to_vec(),
    };
    let local = [
        MetaEvent::RemoveAttr { ino },
        MetaEvent::SetAttr { attr },
        echo.clone(),
    ];
    assert_eq!(
        RemoteApplyCoordinator::project_local_batch(&local).events,
        vec![echo.clone()]
    );
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(&local, &[echo], None).unwrap(),
        Some(3)
    );
}

#[test]
fn self_batch_prefix_matching_bounds_work_for_long_late_and_missing_matches() {
    use crate::pg_engine::remote_apply::LOCAL_PROJECTION_WORK;

    for backlog in [1024, 2048, 8192] {
        let (_dir, pg) = temp_pg_engine_for_unit();
        let start = pg.flushed_event_seq.load(Ordering::SeqCst);
        let deletions = (1..=backlog).map(|id| (id, 0)).collect::<Vec<_>>();
        pg.local.add_pending_deletions(&deletions).unwrap();
        pg.local
            .set_xattr(ROOT_INO, b"user.echo", b"match", 0)
            .unwrap();
        // The echo carries only SetXattr; the trailing ctime SetAttr stays local.
        let end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap() - 1;
        let coordinator = RemoteApplyCoordinator::new(&pg.local);
        let txn = pg.local.begin_write_txn().unwrap();
        for (value, expected) in [(b"match".as_slice(), Some(end)), (b"absent", None)] {
            let echo = vec![MetaEvent::SetXattr {
                ino: ROOT_INO,
                name: b"user.echo".to_vec(),
                value: value.to_vec(),
                flags: 0,
            }];
            LOCAL_PROJECTION_WORK.with(|work| work.set(0));
            let started = Instant::now();
            assert_eq!(
                coordinator
                    .apply_decoded_batches_in_txn(
                        &txn,
                        vec![DecodedReplayBatch {
                            batch_version: 1,
                            events: echo,
                            is_self_batch: true
                        }],
                        None,
                        RemoteReplayApplyContext {
                            last_seq: 0,
                            current_namespace_version: 0,
                            flushed_event_seq: start,
                            next_event_seq: end,
                            initial_overlay: OverlayConflictSets::default(),
                        },
                        None,
                    )
                    .unwrap()
                    .flushed_event_seq,
                expected,
            );
            let work = LOCAL_PROJECTION_WORK.with(std::cell::Cell::get);
            eprintln!(
                "backlog={backlog} match={} projection_work={work} replay_us={}",
                expected.is_some(),
                started.elapsed().as_micros()
            );
            // One context visit per local-only event, then visibility and
            // projection/comparison for the echo; 8x leaves fixed overhead room
            // while rejecting repeated growing-prefix scans.
            assert!(
                work <= 8 * (backlog as usize + 1),
                "repeated prefix work: {work}"
            );
        }
        txn.abort().unwrap();
    }
}

#[test]
fn self_batch_prefix_matching_preserves_context_changes_and_earliest_match() {
    let ino = ROOT_INO + 10;
    let parent = MetaEvent::SetAttr {
        attr: InodeAttr::new_dir(ROOT_INO, ROOT_INO, 0, 0, 0o755),
    };
    let entry = MetaEvent::AddEntry {
        parent: ROOT_INO,
        name: b"draft".to_vec(),
        entry: DirEntryValue {
            ino,
            kind: FileType::RegularFile,
        },
    };
    let mut unready = InodeAttr::new_file(ino, ROOT_INO, 0, 0, 0o644);
    unready.size = 8;
    unready.content_epoch = 1;
    unready.upload_state = UploadState::Uploading;
    let mut committed = unready.clone();
    committed.committed_size = 4;
    committed.committed_content_epoch = 1;
    let empty_draft = MetaEvent::SetAttr {
        attr: InodeAttr::new_file(ino, ROOT_INO, 0, 0, 0o644),
    };
    let publish = MetaEvent::PublishRegularFileBaseSlices {
        ino,
        chunk_slices: vec![],
    };
    let local = vec![
        parent.clone(),
        entry.clone(),
        MetaEvent::SetAttr {
            attr: unready.clone(),
        },
        MetaEvent::SetAttr {
            attr: committed.clone(),
        },
        empty_draft.clone(),
        publish.clone(),
        MetaEvent::RemoveAttr { ino },
        MetaEvent::AddPendingDeletion {
            object_id: 1,
            timestamp: 0,
        },
    ];
    // Hand-derived remote attrs retain committed sizes, even when a later
    // context transition reveals an older local attr.
    unready.size = 0;
    committed.size = 4;
    let revealed = vec![
        parent.clone(),
        entry.clone(),
        MetaEvent::SetAttr { attr: unready },
        MetaEvent::SetAttr { attr: committed },
    ];
    let mut published = revealed.clone();
    published.extend([empty_draft, publish]);
    let mut removed = published.clone();
    removed.push(MetaEvent::RemoveAttr { ino });
    for (batch, expected) in [
        (vec![parent.clone()], Some(1)),
        (vec![parent, entry], Some(2)),
        (revealed, Some(4)),
        (published.clone(), Some(6)),
        (removed, Some(7)),
        (vec![MetaEvent::RemoveAttr { ino }], None),
        (vec![], None),
    ] {
        assert_eq!(
            RemoteApplyCoordinator::matching_local_prefix(&local, &batch, None).unwrap(),
            expected
        );
    }
    assert!(
        RemoteApplyCoordinator::project_local_batch(&local[..3])
            .events
            .is_empty()
    );
    assert!(
        RemoteApplyCoordinator::project_local_batch(&local[..5])
            .events
            .is_empty()
    );
    assert_eq!(
        RemoteApplyCoordinator::project_local_batch(&local[..6]).events,
        published
    );
}

#[test]
fn self_batch_prefix_matching_hides_namespace_from_overlay_evidence() {
    let ino = ROOT_INO + 10;
    let removal = MetaEvent::RemoveEntry {
        parent: ROOT_INO,
        name: b"draft".to_vec(),
    };
    let local = vec![
        MetaEvent::SetAttr {
            attr: InodeAttr::new_dir(ROOT_INO, ROOT_INO, 0, 0, 0o755),
        },
        MetaEvent::AddEntry {
            parent: ROOT_INO,
            name: b"draft".to_vec(),
            entry: DirEntryValue {
                ino,
                kind: FileType::RegularFile,
            },
        },
        MetaEvent::SetRegularFileOverlaySlices {
            ino,
            chunk_slices: fixture_payload_slices(
                0,
                Some(&PayloadRef::new_partial(1, 8)),
                PayloadRefState::LocalOnly,
            )
            .unwrap(),
        },
        removal.clone(),
    ];
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(&local, &[removal], None).unwrap(),
        Some(4)
    );
}

#[test]
fn self_batch_prefix_matching_bounds_context_revisits_and_observes_cancellation() {
    use crate::pg_engine::remote_apply::LOCAL_PROJECTION_WORK;

    let ino = ROOT_INO + 10;
    let mut unready = InodeAttr::new_file(ino, ROOT_INO, 0, 0, 0o644);
    unready.size = 8;
    unready.content_epoch = 1;
    unready.upload_state = UploadState::Uploading;
    let mut committed = unready.clone();
    committed.committed_size = 4;
    committed.committed_content_epoch = 1;
    let mut normalized = unready.clone();
    normalized.size = 0;
    let mut normalized_committed = committed.clone();
    normalized_committed.size = 4;
    let backlog = 2048;
    let mut local = vec![MetaEvent::SetAttr { attr: unready }; backlog];
    local.push(MetaEvent::SetAttr { attr: committed });
    let mut remote = vec![MetaEvent::SetAttr { attr: normalized }; backlog];
    remote.push(MetaEvent::SetAttr {
        attr: normalized_committed,
    });
    LOCAL_PROJECTION_WORK.with(|work| work.set(0));
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(&local, &remote, None).unwrap(),
        Some(backlog + 1)
    );
    let work = LOCAL_PROJECTION_WORK.with(std::cell::Cell::get);
    // Context/visibility scan, one reveal revisit per earlier attr, and
    // projection/comparison per visible attr: below eight visits per input.
    assert!(
        work <= 8 * local.len(),
        "revisited growing hidden prefix: {work}"
    );

    // Cancel after the last input event, while its context change is revealing
    // earlier attrs. No new input remains to trigger an outer-loop check.
    LOCAL_PROJECTION_WORK.with(|work| work.set(0));
    let cancellation_work = 2 * backlog + backlog / 2;
    let cancelled = || LOCAL_PROJECTION_WORK.with(|work| work.get() > cancellation_work);
    let execution =
        RemoteReplayExecution::new(Instant::now() + Duration::from_secs(60), &cancelled);
    assert!(matches!(
        RemoteApplyCoordinator::matching_local_prefix(&local, &remote, Some(&execution)),
        Err(MetaError::CatchUpCancelled)
    ));
    assert!(LOCAL_PROJECTION_WORK.with(|work| work.get()) <= cancellation_work + 2);
}

#[test]
fn self_batch_acknowledges_projected_prefix_with_filtered_overlay_events() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = pg
        .create_file(ROOT_INO, b"projected-self-ack.bin", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&pg, file.ino, 4096, 1);
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("ack setup events");

    let payload = PayloadRef::new_partial(77_004, 4096);
    let start = pg.flushed_event_seq.load(Ordering::SeqCst);
    pg.stage_payload_slice(file.ino, 0, &payload)
        .expect("stage local overlay");
    assert!(
        pg.mark_regular_file_overlay_object_uploaded_if_matches(file.ino, 1, payload.object_id)
            .expect("mark uploaded"),
        "upload marker must update the local overlay"
    );
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish base graph"),
        "base graph publish must succeed"
    );
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let events = pg
        .local
        .read_events_range(start, end)
        .expect("read local events");
    let projected = RemoteApplyCoordinator::project_remote_events(&events);
    assert!(
        events.len() > projected.len(),
        "setup should include local-only overlay events before the remote-visible publish"
    );

    pg.flushed_event_seq.store(start, Ordering::SeqCst);
    acknowledge_local_prefix_from_self_batch(&pg, &projected).expect("ack projected self batch");

    assert_eq!(
        pg.flushed_event_seq.load(Ordering::SeqCst),
        end,
        "self-batch ack must advance over the raw local events that produced the projected batch"
    );
}

#[test]
fn first_publication_carries_parent_times_after_hidden_draft_ack() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.flushed_event_seq.load(Ordering::SeqCst);
    let mut parent = pg.create_dir(ROOT_INO, b"frames", 0, 0, 0o755).unwrap();
    parent.mtime = 1;
    parent.ctime = 1;
    pg.set_attr(&parent).unwrap();
    let file = pg.create_file(parent.ino, b"frame", 0, 0, 0o644).unwrap();
    let touched = pg.get_attr(parent.ino).unwrap();
    pg.create_dir(ROOT_INO, b"visible", 0, 0, 0o755).unwrap();
    let project = |start, end| {
        let events = pg.local.read_events_range(start, end).unwrap();
        RemoteApplyCoordinator::project_local_batch(&events).events
    };
    let initial = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let before = project(start, initial);
    pg.local.apply_replica_events_to_base(&before).unwrap();
    assert!(pg.local.get_base_attr(file.ino).unwrap().is_none());
    assert_eq!(pg.local.get_base_attr(parent.ino).unwrap(), Some(parent));
    pg.local_journal()
        .persist_flushed_event_seq(initial)
        .unwrap();

    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 0)
            .unwrap()
    );
    let after = project(initial, pg.local.get_counter(NEXT_EVENT_SEQ).unwrap());
    pg.local.apply_replica_events_to_base(&after).unwrap();
    assert_eq!(pg.local.get_base_attr(touched.ino).unwrap(), Some(touched));
    assert!(
        !pg.inode_sync_evidence(file.parent, false)
            .unwrap()
            .metadata_pending
    );
}

#[test]
fn first_publication_does_not_replay_conflicting_parent_attributes() {
    for newer in [false, true] {
        let (_dir, pg) = temp_pg_engine_for_unit();
        let dir = pg.create_dir(ROOT_INO, b"frames", 0, 0, 0o755).unwrap();
        let file = pg.create_file(dir.ino, b"frame", 0, 0, 0o644).unwrap();
        let mut base = pg.get_attr(dir.ino).unwrap();
        if newer {
            base.mtime += 1;
            base.ctime += 1;
        } else {
            base.mode = 0o700;
            base.mtime -= 1;
            base.ctime -= 1;
        }
        pg.local
            .apply_replica_events_to_base(&[MetaEvent::SetAttr { attr: base }])
            .unwrap();
        let start = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
        assert!(
            pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 0)
                .unwrap()
        );
        let end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
        let events = pg.local.read_events_range(start, end).unwrap();
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, MetaEvent::SetAttr { attr } if attr.ino == dir.ino))
        );
    }
}

#[test]
fn self_batch_acknowledges_contextually_filtered_draft_before_visible_namespace() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.flushed_event_seq.load(Ordering::SeqCst);
    pg.create_file(ROOT_INO, b"unpublished-draft.bin", 0, 0, 0o644)
        .expect("create unpublished draft");
    pg.create_dir(ROOT_INO, b"visible-dir", 0, 0, 0o755)
        .expect("create visible directory");
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let local_events = pg
        .local
        .read_events_range(start, end)
        .expect("read local events");
    let projected = RemoteApplyCoordinator::project_local_batch(&local_events);

    assert_eq!(
        RemoteApplyCoordinator::new(&pg.local)
            .acknowledge_local_prefix_from_self_batch(&projected.events, start, end)
            .expect("ack projected self batch"),
        Some(end),
        "self-ack must use the same contextual projection as publication"
    );
}

#[test]
fn self_batch_acknowledges_prefix_without_retiring_later_local_only_draft() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.flushed_event_seq.load(Ordering::SeqCst);
    pg.create_dir(ROOT_INO, b"visible-dir", 0, 0, 0o755)
        .expect("create visible directory");
    let published_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("published end");
    let published_events = pg
        .local
        .read_events_range(start, published_end)
        .expect("read published events");
    let self_batch = RemoteApplyCoordinator::project_local_batch(&published_events);

    pg.create_file(ROOT_INO, b"later-unpublished-draft.bin", 0, 0, 0o644)
        .expect("create later unpublished draft");
    let current_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("current end");

    assert_eq!(
        RemoteApplyCoordinator::new(&pg.local)
            .acknowledge_local_prefix_from_self_batch(&self_batch.events, start, current_end)
            .expect("ack published self batch"),
        Some(published_end),
        "self-ack must retain a later local-only journal suffix"
    );
}

#[test]
fn self_batch_namespace_mutation_advances_namespace_version_token() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let attr = InodeAttr::new_file(ROOT_INO + 10, ROOT_INO, 0, 0, 0o644);
    let batch_version = 17;

    apply_decoded_foreign_batches_locked(
        &pg,
        vec![DecodedReplayBatch {
            batch_version,
            events: vec![
                MetaEvent::SetAttr { attr },
                MetaEvent::AddEntry {
                    parent: ROOT_INO,
                    name: b"self-visible-namespace.txt".to_vec(),
                    entry: DirEntryValue {
                        ino: ROOT_INO + 10,
                        kind: FileType::RegularFile,
                    },
                },
            ],
            is_self_batch: true,
        }],
        None,
        0,
    )
    .expect("apply visible self namespace batch");

    assert_eq!(
        pg.local_version.load(Ordering::SeqCst),
        batch_version,
        "self-visible replay must still advance the metadata token"
    );
    assert_eq!(
        pg.namespace_version.load(Ordering::SeqCst),
        batch_version,
        "self-visible namespace replay must advance the namespace token for VFS invalidation"
    );
}

#[test]
fn self_batch_reconcile_uses_overlay_after_ack_for_dentries() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.flushed_event_seq.load(Ordering::SeqCst);
    let entry = pg
        .create_dir(ROOT_INO, b"self-visible-dir", 0, 0, 0o755)
        .expect("create local dir");
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let events = pg.local.read_events_range(start, end).expect("read events");
    let projected = RemoteApplyCoordinator::project_local_batch(&events);
    let dentry_key = encode_dentry_key(ROOT_INO, b"self-visible-dir");
    pg.local
        .apply_replica_serving_state(&[MetaEvent::AddEntry {
            parent: ROOT_INO,
            name: b"self-visible-dir".to_vec(),
            entry: DirEntryValue {
                ino: ROOT_INO,
                kind: FileType::Directory,
            },
        }])
        .expect("simulate stale serving dentry before self replay");
    let initial_overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("initial overlay");
    assert!(
        initial_overlay.dentry_keys.contains(&dentry_key),
        "unacknowledged local dentry must be protected before self-batch replay"
    );
    assert_eq!(
        pg.lookup(ROOT_INO, b"self-visible-dir")
            .expect("stale serving dentry visible before self replay")
            .ino,
        ROOT_INO,
        "test setup should leave a stale serving overlay for the self dentry"
    );

    let outcome = RemoteApplyCoordinator::new(&pg.local)
        .apply_decoded_batches(
            vec![DecodedReplayBatch {
                batch_version: 1,
                events: projected.events,
                is_self_batch: true,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: start,
                next_event_seq: end,
                initial_overlay,
            },
        )
        .expect("apply self batch");

    assert_eq!(outcome.flushed_event_seq, Some(end));
    assert_eq!(
        pg.lookup(ROOT_INO, b"self-visible-dir")
            .expect("self dentry restored from base after ack")
            .ino,
        entry.ino
    );
}

#[test]
fn self_replay_ack_before_foreign_append_releases_repair_restored_protection() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let self_start = pg.flushed_event_seq.load(Ordering::SeqCst);
    let file = create_published_small_file(&pg, ROOT_INO, b"repaired-acked-append.txt", 77_201);
    let self_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("self end");
    let self_events = pg
        .local
        .read_events_range(self_start, self_end)
        .expect("read self events");
    let self_batch = RemoteApplyCoordinator::project_local_batch(&self_events);
    let published = pg.get_attr(file.ino).expect("published attr");
    assert_eq!(published.upload_state, UploadState::Ready);

    // Startup after redb repair restores the unacknowledged local journal into the
    // serving tables, including overlay rows for content the self batch already published.
    let restored_overlay = fixture_payload_slices(
        0,
        Some(&PayloadRef::new_partial(77_201, 64)),
        PayloadRefState::Uploaded,
    )
    .expect("build restored overlay");
    pg.local
        .apply_replica_serving_state(&[
            MetaEvent::SetAttr {
                attr: published.clone(),
            },
            MetaEvent::SetRegularFileOverlaySlices {
                ino: file.ino,
                chunk_slices: restored_overlay,
            },
        ])
        .expect("restore repaired local overlay");
    assert!(
        pg.local
            .has_local_regular_file_overlay(file.ino)
            .expect("check restored overlay"),
        "repair setup must leave a local overlay for the foreign replay pass"
    );

    // Another client appends after the self publish: Updating, then the appended range
    // and the final Ready attr in the same batch.
    let mut updating = published.clone();
    updating.content_epoch = published.content_epoch + 1;
    updating.upload_state = UploadState::Updating;
    updating.mtime = published.mtime + 1;
    updating.ctime = updating.mtime;
    let mut ready = updating.clone();
    ready.size = 100;
    ready.committed_size = 100;
    ready.committed_content_epoch = ready.content_epoch;
    ready.upload_state = UploadState::Ready;
    let mut existing = SliceRecord::new(
        SliceId(0),
        SliceOrder(0),
        SliceRange::new(0, 64).expect("existing slice range"),
        PayloadRef::new_partial(77_201, 64),
    );
    existing.payload_state = PayloadRefState::Published;
    let mut appended = SliceRecord::new(
        SliceId(1),
        SliceOrder(1),
        SliceRange::new(64, 100).expect("appended slice range"),
        PayloadRef::new_partial(77_202, 36),
    );
    appended.payload_state = PayloadRefState::Published;
    let foreign_events = vec![
        MetaEvent::SetAttr { attr: updating },
        MetaEvent::PublishRegularFileBaseSlices {
            ino: file.ino,
            chunk_slices: vec![(ChunkId(0), vec![existing, appended])],
        },
        MetaEvent::SetAttr {
            attr: ready.clone(),
        },
    ];

    RemoteApplyCoordinator::new(&pg.local)
        .apply_decoded_batches(
            vec![
                DecodedReplayBatch {
                    batch_version: 1,
                    events: self_batch.events,
                    is_self_batch: true,
                },
                DecodedReplayBatch {
                    batch_version: 2,
                    events: foreign_events,
                    is_self_batch: false,
                },
            ],
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: self_start,
                next_event_seq: self_end,
                initial_overlay: self_batch.overlay,
            },
        )
        .expect("replay self and foreign batches");

    let served = pg.get_attr(file.ino).expect("served attr");
    assert_eq!(
        (
            served.upload_state,
            served.size,
            served.content_epoch,
            served.committed_content_epoch
        ),
        (
            UploadState::Ready,
            ready.size,
            ready.content_epoch,
            ready.committed_content_epoch
        ),
        "an acknowledged self publish must not keep the foreign append out of serving state"
    );
}

#[test]
fn older_foreign_attr_stays_out_of_serving_while_recent_flush_is_unacknowledged() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = create_published_small_file(&pg, ROOT_INO, b"recent-flush-owned.txt", 77_211);
    let journal_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("journal end");
    let published = pg.get_attr(file.ino).expect("published attr");
    assert_eq!(published.upload_state, UploadState::Ready);
    let restored_overlay = fixture_payload_slices(
        0,
        Some(&PayloadRef::new_partial(77_211, 64)),
        PayloadRefState::Uploaded,
    )
    .expect("build restored overlay");
    pg.local
        .apply_replica_serving_state(&[MetaEvent::SetRegularFileOverlaySlices {
            ino: file.ino,
            chunk_slices: restored_overlay,
        }])
        .expect("restore local overlay");

    // The page ends before the recent flush's self batch, so only that flush owns the inode.
    let mut older_foreign = published.clone();
    older_foreign.content_epoch = published.content_epoch + 1;
    older_foreign.upload_state = UploadState::Updating;
    let mut recent_flush_overlay = OverlayConflictSets::default();
    recent_flush_overlay.attr_inodes.insert(file.ino);
    recent_flush_overlay.block_inodes.insert(file.ino);

    RemoteApplyCoordinator::new(&pg.local)
        .apply_decoded_batches(
            vec![DecodedReplayBatch {
                batch_version: 1,
                events: vec![MetaEvent::SetAttr {
                    attr: older_foreign,
                }],
                is_self_batch: false,
            }],
            Some(&RecentFlush {
                batch_version: 2,
                overlay: recent_flush_overlay,
            }),
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: journal_end,
                next_event_seq: journal_end,
                initial_overlay: OverlayConflictSets::default(),
            },
        )
        .expect("replay foreign batch before recent flush");

    let served = pg.get_attr(file.ino).expect("served attr");
    assert_eq!(
        (served.upload_state, served.content_epoch),
        (published.upload_state, published.content_epoch),
        "an unacknowledged recent flush must keep an older foreign attr out of serving state"
    );
}

#[test]
fn self_replay_ack_clears_stale_foreign_regular_file_protection_after_repair() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = create_published_small_file(&pg, ROOT_INO, b"repaired-self-publish.bin", 77_101);
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("acknowledge setup");

    let foreign_attr = pg.get_attr(file.ino).expect("foreign ready attr");
    let self_start = setup_end;
    let self_payload = PayloadRef::new_partial(77_102, 270);
    pg.stage_payload_slice(file.ino, 0, &self_payload)
        .expect("stage self payload");
    set_file_state(&pg, file.ino, 270, 7);
    assert!(
        pg.mark_regular_file_overlay_object_uploaded_if_matches(
            file.ino,
            7,
            self_payload.object_id
        )
        .expect("mark self payload uploaded")
    );
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 7)
            .expect("publish self payload")
    );
    let self_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("self end");
    let self_events = pg
        .local
        .read_events_range(self_start, self_end)
        .expect("read self events");
    let self_batch = RemoteApplyCoordinator::project_local_batch(&self_events);
    let self_attr = pg.get_attr(file.ino).expect("self ready attr");
    assert_eq!(self_attr.size, 270);

    let repaired_attr = foreign_attr.clone();
    let repaired_overlay =
        fixture_payload_slices(0, Some(&self_payload), PayloadRefState::Uploaded)
            .expect("build repaired overlay");
    pg.local
        .apply_replica_serving_state(&[
            MetaEvent::SetAttr {
                attr: repaired_attr,
            },
            MetaEvent::SetRegularFileOverlaySlices {
                ino: file.ino,
                chunk_slices: repaired_overlay,
            },
        ])
        .expect("restore repaired local overlay and serving attr");
    assert!(
        pg.local
            .has_local_regular_file_overlay(file.ino)
            .expect("check repaired overlay"),
        "repair setup must leave a local overlay for the foreign replay pass"
    );

    let foreign_events = vec![MetaEvent::SetAttr { attr: foreign_attr }];
    let initial_overlay = self_batch.overlay.clone();
    let foreign_conflicts = RemoteApplyCoordinator::new(&pg.local)
        .current_regular_file_overlay_conflicts_for_batch(&foreign_events)
        .expect("collect foreign replay protection");
    assert!(foreign_conflicts.attr_inodes.contains(&file.ino));
    assert!(foreign_conflicts.block_inodes.contains(&file.ino));

    let outcome = RemoteApplyCoordinator::new(&pg.local)
        .apply_decoded_batches(
            vec![
                DecodedReplayBatch {
                    batch_version: 1,
                    events: foreign_events,
                    is_self_batch: false,
                },
                DecodedReplayBatch {
                    batch_version: 2,
                    events: self_batch.events,
                    is_self_batch: true,
                },
            ],
            Some(&RecentFlush {
                batch_version: 2,
                overlay: initial_overlay.clone(),
            }),
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: self_start,
                next_event_seq: self_end,
                initial_overlay,
            },
        )
        .expect("replay foreign and self batches");

    assert!(outcome.changed);
    assert_eq!(outcome.flushed_event_seq, Some(self_end));
    let restored = pg.get_attr(file.ino).expect("restored serving attr");
    assert_eq!(restored.size, self_attr.size);
    assert_eq!(restored.content_epoch, self_attr.content_epoch);
    assert_eq!(
        pg.lookup_regular_file_slices(file.ino, 0, restored.size)
            .expect("restored serving slices")
            .into_iter()
            .filter_map(|span| span.payload.map(|payload| payload.object_id))
            .collect::<Vec<_>>(),
        vec![self_payload.object_id]
    );
}

#[test]
fn foreign_unlink_after_local_rename_removes_destination_alias() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = create_published_small_file(&pg, ROOT_INO, b"file.txt", 77_010);
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("ack published setup");

    pg.rename(ROOT_INO, b"file.txt", ROOT_INO, b"renamed.txt")
        .expect("local rename");
    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay conflicts");
    assert!(pg.lookup(ROOT_INO, b"renamed.txt").is_ok());

    apply_foreign_batch(
        &pg,
        &[
            MetaEvent::RemoveEntry {
                parent: ROOT_INO,
                name: b"file.txt".to_vec(),
            },
            MetaEvent::RemoveAttr { ino: file.ino },
        ],
        &overlay,
        &HashSet::new(),
    )
    .expect("apply foreign unlink");

    assert!(pg.lookup(ROOT_INO, b"file.txt").is_err());
    assert!(pg.lookup(ROOT_INO, b"renamed.txt").is_err());
    assert!(pg.get_attr(file.ino).is_err());
}

#[test]
fn foreign_unlink_reconciles_published_rename_alias_while_inode_is_open() {
    use crate::coherence::InvalidationIntent;

    for (with_gap, completed) in [(false, false), (false, true), (true, false), (true, true)] {
        let (_dir, pg) = temp_pg_engine_for_unit();
        let file = create_published_small_file(&pg, ROOT_INO, b"file.txt", 77_013);
        let gap_start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("gap start");
        pg.local_journal()
            .persist_flushed_event_seq(gap_start)
            .expect("ack setup");
        if with_gap {
            pg.local
                .set_xattr(ROOT_INO, b"user.cursor-gap", b"local", 0)
                .expect("append cursor barrier");
        }
        let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("rename start");
        if with_gap {
            pg.local_journal()
                .reject_local_event_ranges(&[LocalEventRange {
                    start: gap_start,
                    end: start,
                }])
                .expect("retain cursor barrier");
        }
        pg.rename(ROOT_INO, b"file.txt", ROOT_INO, b"renamed.txt")
            .expect("local rename");
        let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("rename end");
        let range = LocalEventRange { start, end };
        // Production completes a visible range only after publishing it.
        pg.local_journal()
            .mark_local_event_ranges_published(&[range])
            .expect("publish rename");
        if completed {
            pg.local_journal()
                .complete_local_event_ranges(&[range])
                .expect("complete rename");
        }
        pg.link(file.ino, ROOT_INO, b"pending-link.txt")
            .expect("pending link");
        pg.note_active_open_inode(file.ino);
        let next_event_seq = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
        let flushed_event_seq = pg.flushed_event_seq.load(Ordering::SeqCst);
        let initial_overlay = pg
            .local_journal()
            .local_overlay_conflicts()
            .expect("overlay");
        assert!(initial_overlay.remove_attr_inodes.contains(&file.ino));
        assert!(
            !initial_overlay
                .dentry_keys
                .contains(&encode_dentry_key(ROOT_INO, b"renamed.txt"))
        );
        journaled_invalidation_intents(&pg);

        pg.local_journal()
            .apply_replay_page_atomically(
                vec![DecodedReplayBatch {
                    batch_version: 1,
                    events: vec![
                        MetaEvent::RemoveAttr { ino: file.ino },
                        MetaEvent::RemoveEntry {
                            parent: ROOT_INO,
                            name: b"file.txt".to_vec(),
                        },
                    ],
                    is_self_batch: false,
                }],
                None,
                RemoteReplayApplyContext {
                    last_seq: 0,
                    current_namespace_version: 0,
                    flushed_event_seq,
                    next_event_seq,
                    initial_overlay,
                },
            )
            .expect("replay foreign unlink");

        assert!(pg.lookup(ROOT_INO, b"file.txt").is_err());
        assert!(
            pg.lookup(ROOT_INO, b"renamed.txt").is_err(),
            "published alias must disappear (with_gap={with_gap}, completed={completed})"
        );
        assert!(
            pg.get_attr(file.ino).is_ok(),
            "open handle keeps inode state"
        );
        assert_eq!(
            pg.lookup(ROOT_INO, b"pending-link.txt")
                .expect("pending link survives")
                .ino,
            file.ino
        );
        assert_eq!(
            pg.flushed_event_seq.load(Ordering::SeqCst),
            flushed_event_seq
        );
        assert!(
            journaled_invalidation_intents(&pg)
                .iter()
                .any(|intent| matches!(
                    intent, InvalidationIntent::Entry { name, ino: Some(ino), .. }
                        if name.as_slice() == b"renamed.txt" && *ino == file.ino
                )),
            "removed alias must invalidate its cached binding"
        );
        pg.note_inactive_open_inode(file.ino);
    }
}

#[test]
fn foreign_rename_removes_published_local_loser_across_cursor_gap() {
    use crate::coherence::InvalidationIntent;

    for completed in [false, true] {
        let (_dir, pg) = temp_pg_engine_for_unit();
        let gap_start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("gap start");
        pg.local
            .set_xattr(ROOT_INO, b"user.cursor-gap", b"local", 0)
            .expect("append cursor barrier");
        let published_start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("publish start");
        pg.local_journal()
            .reject_local_event_ranges(&[LocalEventRange {
                start: gap_start,
                end: published_start,
            }])
            .expect("retain cursor barrier");
        let file = create_published_small_file(&pg, ROOT_INO, b"source.txt", 77_011);
        pg.rename(ROOT_INO, b"source.txt", ROOT_INO, b"renamed-a.txt")
            .expect("local rename");
        let published_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("publish end");
        let range = LocalEventRange {
            start: published_start,
            end: published_end,
        };
        // Production completes a visible range only after publishing it.
        pg.local_journal()
            .mark_local_event_ranges_published(&[range])
            .expect("publish range");
        if completed {
            pg.local_journal()
                .complete_local_event_ranges(&[range])
                .expect("complete range");
        }
        pg.link(file.ino, ROOT_INO, b"pending-link.txt")
            .expect("create pending local hardlink");
        let next_event_seq = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
        let initial_overlay = pg
            .local_journal()
            .local_overlay_conflicts()
            .expect("overlay");
        journaled_invalidation_intents(&pg);

        pg.local_journal()
            .apply_replay_page_atomically(
                vec![DecodedReplayBatch {
                    batch_version: 1,
                    events: vec![MetaEvent::RenameEntry {
                        parent: ROOT_INO,
                        name: b"source.txt".to_vec(),
                        new_parent: ROOT_INO,
                        new_name: b"renamed-b.txt".to_vec(),
                        entry: DirEntryValue {
                            ino: file.ino,
                            kind: FileType::RegularFile,
                        },
                        displaced_set_attr: Box::new(None),
                        displaced_remove_attr_ino: None,
                        moved_dir_attr: Box::new(None),
                        old_parent_attr: Box::new(None),
                        new_parent_attr: Box::new(None),
                    }],
                    is_self_batch: false,
                }],
                None,
                RemoteReplayApplyContext {
                    last_seq: 0,
                    current_namespace_version: 0,
                    flushed_event_seq: gap_start,
                    next_event_seq,
                    initial_overlay,
                },
            )
            .expect("apply foreign rename winner");

        assert!(pg.lookup(ROOT_INO, b"source.txt").is_err());
        assert!(
            pg.lookup(ROOT_INO, b"renamed-a.txt").is_err(),
            "published loser must disappear (completed={completed})"
        );
        for name in [b"renamed-b.txt".as_slice(), b"pending-link.txt".as_slice()] {
            assert_eq!(
                pg.lookup(ROOT_INO, name)
                    .expect("visible winner or pending link")
                    .ino,
                file.ino
            );
        }
        assert_eq!(pg.flushed_event_seq.load(Ordering::SeqCst), gap_start);
        assert!(
            journaled_invalidation_intents(&pg)
                .iter()
                .any(|intent| matches!(
                    intent,
                    InvalidationIntent::Entry { name, ino: Some(ino), .. }
                        if name.as_slice() == b"renamed-a.txt" && *ino == file.ino
                )),
            "removed loser must invalidate its cached binding"
        );
    }
}

#[test]
fn foreign_unlink_during_local_append_removes_serving_dentry() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = create_published_small_file(&pg, ROOT_INO, b"append-target.txt", 77_011);
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("ack published setup");

    set_file_state(&pg, file.ino, 64 + u64::from(DEFAULT_BLOCK_SIZE), 2);
    let local_tail = PayloadRef::new_partial(77_012, DEFAULT_BLOCK_SIZE);
    pg.stage_payload_slice(file.ino, 1, &local_tail)
        .expect("stage local append overlay");
    let local_append_start = pg.flushed_event_seq.load(Ordering::SeqCst);
    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay conflicts");
    assert!(overlay.block_inodes.contains(&file.ino));
    assert!(pg.lookup(ROOT_INO, b"append-target.txt").is_ok());
    let batch = [
        MetaEvent::RemoveEntry {
            parent: ROOT_INO,
            name: b"append-target.txt".to_vec(),
        },
        MetaEvent::RemoveAttr { ino: file.ino },
    ];
    let current_regular_file_conflicts = RemoteApplyCoordinator::new(&pg.local)
        .current_regular_file_overlay_conflicts_for_batch(&batch)
        .expect("collect current regular-file conflicts");
    assert!(
        current_regular_file_conflicts
            .block_inodes
            .contains(&file.ino)
    );
    assert!(
        current_regular_file_conflicts.dentry_keys.is_empty(),
        "regular-file overlay protection must not mask the foreign unlink path"
    );

    apply_foreign_batch(&pg, &batch, &overlay, &HashSet::new()).expect("apply foreign unlink");

    assert!(
        matches!(
            pg.lookup(ROOT_INO, b"append-target.txt"),
            Err(MetaError::EntryNotFound { .. })
        ),
        "foreign unlink must remove namespace visibility even when local append state is preserved"
    );
    assert!(
        pg.get_attr(file.ino).is_ok(),
        "accepted local payload state may remain observable by inode"
    );

    mark_overlay_objects_uploaded(&pg, file.ino, 2, &[local_tail.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 2)
            .expect("publish local append"),
        "local append publish should still succeed by inode"
    );
    let local_append_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let local_events = pg
        .local
        .read_events_range(local_append_start, local_append_end)
        .expect("read local append events");
    let projected_self_batch = RemoteApplyCoordinator::project_remote_events(&local_events);
    acknowledge_local_prefix_from_self_batch(&pg, &projected_self_batch)
        .expect("ack local append self batch");

    assert!(
        matches!(
            pg.lookup(ROOT_INO, b"append-target.txt"),
            Err(MetaError::EntryNotFound { .. })
        ),
        "self-ack of the local append must not resurrect the deleted path"
    );
}

#[test]
fn replay_preserves_open_inode_after_self_ack() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = create_published_small_file(&pg, ROOT_INO, b"open", 77_220);
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    pg.local_journal().persist_flushed_event_seq(start).unwrap();
    pg.create_dir(ROOT_INO, b"ack", 0, 0, 0o755).unwrap();
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let events = pg.local.read_events_range(start, end).unwrap();
    let first = DecodedReplayBatch {
        batch_version: 1,
        events: RemoteApplyCoordinator::project_local_batch(&events).events,
        is_self_batch: true,
    };
    let outcome = replay_unlink_after_overlay_refresh(&pg, file.ino, start, first);
    assert_eq!(outcome, Some(end));
}

#[test]
fn replay_preserves_open_inode_after_losing_child_purge() {
    use crate::trash::{MetaVolumeSettings, RETAINED_RECEIPT_XATTR, RetainedEntryState};

    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = create_published_small_file(&pg, ROOT_INO, b"open", 77_221);
    pg.local.compare_and_set_trash_days(0, 7).unwrap().unwrap();
    let dir = pg
        .local
        .create_dir(ROOT_INO, b"folder", 0, 0, 0o755)
        .unwrap();
    let child = pg.local.create_dir(dir.ino, b"empty", 0, 0, 0o755).unwrap();
    let store = pg
        .local
        .create_dir(ROOT_INO, b"private", 0, 0, 0o700)
        .unwrap();
    let receipt = pg.local.next_inode().unwrap();
    pg.local
        .retain_namespace_entry(ROOT_INO, b"folder", store.ino, receipt)
        .unwrap();
    let mut winner = pg.local.retained_entry(receipt).unwrap().unwrap();
    winner.state = RetainedEntryState::Restored {
        parent: ROOT_INO,
        name: b"restored".to_vec(),
    };
    winner.revision = 1;
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    pg.local_journal().persist_flushed_event_seq(start).unwrap();
    pg.local
        .purge_retained_child(receipt, dir.ino, b"empty", child.ino, true)
        .unwrap();
    let first = DecodedReplayBatch {
        batch_version: 1,
        events: vec![MetaEvent::SetXattr {
            ino: receipt,
            name: RETAINED_RECEIPT_XATTR.to_vec(),
            value: serde_json::to_vec(&winner).unwrap(),
            flags: 0,
        }],
        is_self_batch: false,
    };
    replay_unlink_after_overlay_refresh(&pg, file.ino, start, first);
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let retired = pg.local.read_events_range(start, end).unwrap();
    assert!(!retired.is_empty());
    assert!(
        RemoteApplyCoordinator::project_local_batch(&retired)
            .events
            .is_empty()
    );
}

fn replay_unlink_after_overlay_refresh(
    pg: &PgMetaEngine,
    ino: Ino,
    start: u64,
    first: DecodedReplayBatch,
) -> Option<u64> {
    pg.note_active_open_inode(ino);
    let unlink = DecodedReplayBatch {
        batch_version: 2,
        events: vec![
            MetaEvent::RemoveEntry {
                parent: ROOT_INO,
                name: b"open".to_vec(),
            },
            MetaEvent::RemoveAttr { ino },
        ],
        is_self_batch: false,
    };
    let outcome = RemoteApplyCoordinator::new(&pg.local)
        .apply_decoded_batches(
            vec![first, unlink],
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: start,
                next_event_seq: pg.local.get_counter(NEXT_EVENT_SEQ).unwrap(),
                initial_overlay: pg.local_journal().local_overlay_conflicts().unwrap(),
            },
        )
        .unwrap();
    assert!(matches!(
        pg.lookup(ROOT_INO, b"open"),
        Err(MetaError::EntryNotFound { .. })
    ));
    assert_eq!(pg.get_attr(ino).unwrap().size, 64);
    outcome.flushed_event_seq
}

#[test]
fn replay_rename_page_reconciles_displaced_inode_after_self_ack() {
    for (has_alias, open) in [(true, false), (false, false), (false, true), (true, true)] {
        let (_dir, pg) = temp_pg_engine_for_unit();
        let source = create_published_small_file(&pg, ROOT_INO, b"source", 77_225);
        let target = create_published_small_file(&pg, ROOT_INO, b"target", 77_226);
        if has_alias {
            pg.link(target.ino, ROOT_INO, b"alias").unwrap();
        }
        let before = pg.get_attr(target.ino).unwrap();
        let start = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
        let setup = pg.local.read_events_range(1, start).unwrap();
        pg.local
            .apply_replica_events_to_base(
                &RemoteApplyCoordinator::project_local_batch(&setup).events,
            )
            .unwrap();
        pg.local_journal().persist_flushed_event_seq(start).unwrap();
        pg.rename(ROOT_INO, b"source", ROOT_INO, b"target").unwrap();
        let end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
        let events = pg.local.read_events_range(start, end).unwrap();
        let projected = RemoteApplyCoordinator::project_local_batch(&events).events;
        assert!(
            projected
                .iter()
                .any(|event| matches!(event, MetaEvent::RenameEntry { .. }))
        );
        // Simulate an older serving mirror surviving repair until the local rename replays.
        pg.local
            .apply_replica_serving_state(&[MetaEvent::SetAttr { attr: before }])
            .unwrap();
        if open {
            pg.note_active_open_inode(target.ino);
        }
        if open && !has_alias {
            pg.local
                .apply_replica_serving_state(&[MetaEvent::AddEntry {
                    parent: ROOT_INO,
                    name: b"obsolete".to_vec(),
                    entry: DirEntryValue {
                        ino: target.ino,
                        kind: FileType::RegularFile,
                    },
                }])
                .unwrap();
            assert_eq!(pg.lookup(ROOT_INO, b"obsolete").unwrap().ino, target.ino);
        }
        let outcome = RemoteApplyCoordinator::new(&pg.local)
            .apply_decoded_batches(
                vec![
                    DecodedReplayBatch {
                        batch_version: 1,
                        events: create_file_events(ROOT_INO + 99_001, ROOT_INO, b"peer"),
                        is_self_batch: false,
                    },
                    DecodedReplayBatch {
                        batch_version: 2,
                        events: projected,
                        is_self_batch: true,
                    },
                ],
                None,
                RemoteReplayApplyContext {
                    last_seq: 0,
                    current_namespace_version: 0,
                    flushed_event_seq: start,
                    next_event_seq: end,
                    initial_overlay: pg.local_journal().local_overlay_conflicts().unwrap(),
                },
            )
            .unwrap();
        assert_eq!(outcome.flushed_event_seq, Some(end));
        assert_eq!(pg.lookup(ROOT_INO, b"target").unwrap().ino, source.ino);
        if has_alias {
            assert_eq!(pg.lookup(ROOT_INO, b"alias").unwrap().ino, target.ino);
            assert_eq!(pg.get_attr(target.ino).unwrap().nlink, 1);
        } else if open {
            assert_eq!(pg.get_attr(target.ino).unwrap().size, 64);
            assert!(matches!(
                pg.lookup(ROOT_INO, b"obsolete"),
                Err(MetaError::EntryNotFound { .. })
            ));
        } else {
            assert!(matches!(
                pg.get_attr(target.ino),
                Err(MetaError::InodeNotFound(_))
            ));
        }
    }
}

fn replay_rename_page(
    pg: &PgMetaEngine,
    start: u64,
    overlay: OverlayConflictSets,
    rename: MetaEvent,
) {
    let batches = vec![DecodedReplayBatch {
        batch_version: 1,
        events: vec![rename],
        is_self_batch: false,
    }];
    RemoteApplyCoordinator::new(&pg.local)
        .with_local_event_overlay_exclusions(
            pg.local_journal().local_event_overlay_exclusions().unwrap(),
        )
        .with_published_prefixes(
            pg.local_journal()
                .unprocessed_local_event_progress()
                .unwrap()
                .published_prefixes,
        )
        .apply_decoded_batches(
            batches,
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: start,
                next_event_seq: pg.local.get_counter(NEXT_EVENT_SEQ).unwrap(),
                initial_overlay: overlay,
            },
        )
        .unwrap();
}

#[test]
fn foreign_rename_preserves_displaced_open_or_dirty_inode() {
    for (open, has_alias, dirty) in [
        (true, false, false),
        (false, false, true),
        (false, true, true),
        (true, true, false),
        (false, true, false),
        (true, true, true),
    ] {
        let (_dir, pg) = temp_pg_engine_for_unit();
        let source = create_published_small_file(&pg, ROOT_INO, b"source", 77_222);
        let target = create_published_small_file(&pg, ROOT_INO, b"target", 77_223);
        if has_alias {
            pg.link(target.ino, ROOT_INO, b"alias").unwrap();
        }
        let setup = pg
            .local
            .read_events_range(1, pg.local.get_counter(NEXT_EVENT_SEQ).unwrap())
            .unwrap();
        pg.local
            .apply_replica_events_to_base(
                &RemoteApplyCoordinator::project_local_batch(&setup).events,
            )
            .unwrap();
        let mut displaced = pg.get_attr(target.ino).unwrap();
        displaced.nlink -= 1;
        let end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
        pg.local_journal().persist_flushed_event_seq(end).unwrap();
        if open {
            pg.note_active_open_inode(target.ino);
        }
        let overlay = pg.local_journal().local_overlay_conflicts().unwrap();
        if dirty {
            // Model a write after the overlay sample. The transaction must also
            // check the displaced inode's current local file state.
            set_file_state(&pg, target.ino, 71, 2);
            pg.stage_payload_slice(target.ino, 1, &PayloadRef::new_partial(77_224, 7))
                .unwrap();
        }
        let rename = MetaEvent::RenameEntry {
            parent: ROOT_INO,
            name: b"source".to_vec(),
            new_parent: ROOT_INO,
            new_name: b"target".to_vec(),
            entry: DirEntryValue {
                ino: source.ino,
                kind: FileType::RegularFile,
            },
            displaced_set_attr: Box::new(has_alias.then_some(displaced)),
            displaced_remove_attr_ino: (!has_alias).then_some(target.ino),
            moved_dir_attr: Box::new(None),
            old_parent_attr: Box::new(None),
            new_parent_attr: Box::new(None),
        };
        replay_rename_page(&pg, end, overlay, rename);
        assert_eq!(pg.lookup(ROOT_INO, b"target").unwrap().ino, source.ino);
        assert!(matches!(
            pg.lookup(ROOT_INO, b"source"),
            Err(MetaError::EntryNotFound { .. })
        ));
        let attr = pg.get_attr(target.ino).unwrap();
        assert_eq!(attr.size, if dirty { 71 } else { 64 });
        if has_alias {
            assert_eq!(pg.lookup(ROOT_INO, b"alias").unwrap().ino, target.ino);
            assert_eq!(attr.nlink, if dirty { 2 } else { 1 });
        }
    }
}

#[test]
fn foreign_rename_preserves_local_moved_directory_attr() {
    check_directory_rename(true);
}

#[test]
fn replay_rename_page_updates_open_directory_parent() {
    check_directory_rename(false);
}

#[test]
fn replay_rename_page_preserves_pending_directory_move_until_self_ack() {
    check_directory_move_through_ack(LocalDirectoryChange::Move, false);
    check_directory_move_through_ack(LocalDirectoryChange::RenameInPlace, false);
}

#[test]
fn replay_rename_page_keeps_published_directory_move_until_self_ack() {
    check_directory_move_through_ack(LocalDirectoryChange::Move, true);
    check_directory_move_through_ack(LocalDirectoryChange::RenameInPlace, true);
}

#[test]
fn replay_rename_page_keeps_moved_parent_after_local_attr_ack() {
    check_directory_move_through_ack(LocalDirectoryChange::ChangeUid, false);
}

#[test]
fn replay_rename_page_reconciles_same_parent_rename_from_stale_source() {
    check_directory_move_through_ack(LocalDirectoryChange::ChangeUidAfterMove, false);
}

enum LocalDirectoryChange {
    Move,
    RenameInPlace,
    ChangeUid,
    ChangeUidAfterMove,
}

fn check_directory_move_through_ack(change: LocalDirectoryChange, published: bool) {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let peer = pg.create_dir(ROOT_INO, b"peer", 0, 0, 0o755).unwrap();
    let local = pg.create_dir(ROOT_INO, b"local", 0, 0, 0o755).unwrap();
    let mut source = pg.create_dir(ROOT_INO, b"source", 0, 0, 0o755).unwrap();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let setup = pg.local.read_events_range(1, start).unwrap();
    pg.local
        .apply_replica_events_to_base(&RemoteApplyCoordinator::project_local_batch(&setup).events)
        .unwrap();
    pg.local_journal().persist_flushed_event_seq(start).unwrap();
    let local_parent = match change {
        LocalDirectoryChange::Move => Some(local.ino),
        LocalDirectoryChange::RenameInPlace => Some(ROOT_INO),
        LocalDirectoryChange::ChangeUid | LocalDirectoryChange::ChangeUidAfterMove => None,
    };
    if let Some(parent) = local_parent {
        pg.rename(ROOT_INO, b"source", parent, b"mine").unwrap();
    } else {
        let mut attr = source.clone();
        attr.uid = 123;
        pg.set_attr(&attr).unwrap();
    }
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let events = pg.local.read_events_range(start, end).unwrap();
    if published {
        let range = LocalEventRange { start, end };
        pg.local_journal()
            .mark_local_event_ranges_published_with_prefix(&[range], Some((2, vec![range])))
            .unwrap();
    }
    source.parent = peer.ino;
    // A peer can still see the directory under its old parent after our
    // previous move to the root. Its rename is then local to that old parent.
    let stale_source = matches!(change, LocalDirectoryChange::ChangeUidAfterMove);
    let rename = MetaEvent::RenameEntry {
        parent: if stale_source { peer.ino } else { ROOT_INO },
        name: b"source".to_vec(),
        new_parent: peer.ino,
        new_name: b"theirs".to_vec(),
        entry: DirEntryValue {
            ino: source.ino,
            kind: FileType::Directory,
        },
        displaced_set_attr: Box::new(None),
        displaced_remove_attr_ino: None,
        moved_dir_attr: Box::new(Some(source.clone())),
        old_parent_attr: Box::new(None),
        new_parent_attr: Box::new(None),
    };
    let overlay = pg.local_journal().local_overlay_conflicts().unwrap();
    if published {
        assert!(overlay.dentry_keys.is_empty());
    }
    replay_rename_page(&pg, start, overlay.clone(), rename);
    let check_binding = || {
        let moved = pg.get_attr(source.ino).unwrap();
        assert!(matches!(
            pg.lookup(ROOT_INO, b"source"),
            Err(MetaError::EntryNotFound { .. })
        ));
        if let Some(parent) = local_parent {
            assert_eq!(pg.lookup(parent, b"mine").unwrap().ino, source.ino);
            assert_eq!(moved.parent, parent);
            assert!(matches!(
                pg.lookup(peer.ino, b"theirs"),
                Err(MetaError::EntryNotFound { .. })
            ));
        } else {
            assert_eq!(pg.lookup(peer.ino, b"theirs").unwrap().ino, source.ino);
            assert_eq!(moved.uid, 123);
            assert_eq!(moved.parent, peer.ino);
        }
    };
    check_binding();
    let outcome = RemoteApplyCoordinator::new(&pg.local)
        .apply_decoded_batches(
            vec![DecodedReplayBatch {
                batch_version: 2,
                events: RemoteApplyCoordinator::project_local_batch(&events).events,
                is_self_batch: true,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 1,
                current_namespace_version: 1,
                flushed_event_seq: start,
                next_event_seq: end,
                initial_overlay: overlay,
            },
        )
        .unwrap();
    check_binding();
    assert_eq!(outcome.flushed_event_seq, Some(end));
}

fn check_directory_rename(dirty: bool) {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let parent = pg.create_dir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap();
    let mut source = pg.create_dir(ROOT_INO, b"source", 0, 0, 0o755).unwrap();
    let target = pg.create_dir(parent.ino, b"target", 0, 0, 0o755).unwrap();
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    pg.local_journal().persist_flushed_event_seq(end).unwrap();
    source.parent = parent.ino;
    if dirty {
        let mut chmod = pg.get_attr(target.ino).unwrap();
        chmod.mode = 0o700;
        pg.set_attr(&chmod).unwrap();
        let mut attr = pg.get_attr(source.ino).unwrap();
        attr.uid = 123;
        pg.set_attr(&attr).unwrap();
    } else {
        pg.note_active_open_inode(source.ino);
    }
    let overlay = pg.local_journal().local_overlay_conflicts().unwrap();
    let rename = MetaEvent::RenameEntry {
        parent: ROOT_INO,
        name: b"source".to_vec(),
        new_parent: parent.ino,
        new_name: b"target".to_vec(),
        entry: DirEntryValue {
            ino: source.ino,
            kind: FileType::Directory,
        },
        displaced_set_attr: Box::new(None),
        displaced_remove_attr_ino: Some(target.ino),
        moved_dir_attr: Box::new(Some(source.clone())),
        old_parent_attr: Box::new(None),
        new_parent_attr: Box::new(None),
    };
    replay_rename_page(&pg, end, overlay, rename);
    assert_eq!(pg.lookup(parent.ino, b"target").unwrap().ino, source.ino);
    assert!(matches!(
        pg.lookup(ROOT_INO, b"source"),
        Err(MetaError::EntryNotFound { .. })
    ));
    let moved = pg.get_attr(source.ino).unwrap();
    if dirty {
        assert_eq!(moved.uid, 123);
    }
    assert_eq!(moved.parent, parent.ino);
    assert!(matches!(
        pg.get_attr(target.ino),
        Err(MetaError::InodeNotFound(_))
    ));
}

#[test]
fn foreign_unlink_during_active_open_handle_preserves_inode_binding() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = create_published_small_file(&pg, ROOT_INO, b"open-target.txt", 77_210);
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("ack published setup");
    pg.note_active_open_inode(file.ino);

    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay conflicts");
    assert!(overlay.remove_attr_inodes.contains(&file.ino));
    assert!(!overlay.attr_inodes.contains(&file.ino));
    assert!(!overlay.block_inodes.contains(&file.ino));
    assert!(pg.lookup(ROOT_INO, b"open-target.txt").is_ok());

    let batch = [
        MetaEvent::RemoveEntry {
            parent: ROOT_INO,
            name: b"open-target.txt".to_vec(),
        },
        MetaEvent::RemoveAttr { ino: file.ino },
    ];

    apply_foreign_batch(&pg, &batch, &overlay, &HashSet::new()).expect("apply foreign unlink");

    assert!(
        matches!(
            pg.lookup(ROOT_INO, b"open-target.txt"),
            Err(MetaError::EntryNotFound { .. })
        ),
        "foreign unlink must remove namespace visibility for new opens"
    );
    assert!(
        pg.get_attr(file.ino).is_ok(),
        "active open handles must keep their inode binding alive by ino"
    );

    pg.note_inactive_open_inode(file.ino);
    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay after close");
    assert!(!overlay.remove_attr_inodes.contains(&file.ino));
    assert!(!overlay.attr_inodes.contains(&file.ino));
    assert!(!overlay.block_inodes.contains(&file.ino));
}

#[test]
fn active_open_handle_can_flush_dirty_attr_after_foreign_unlink() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = create_published_small_file(&pg, ROOT_INO, b"open-target.txt", 77_212);
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("ack published setup");
    pg.note_active_open_inode(file.ino);

    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay conflicts");
    let batch = [
        MetaEvent::RemoveEntry {
            parent: ROOT_INO,
            name: b"open-target.txt".to_vec(),
        },
        MetaEvent::RemoveAttr { ino: file.ino },
    ];
    apply_foreign_batch(&pg, &batch, &overlay, &HashSet::new()).expect("apply foreign unlink");

    let mut dirty_attr = pg
        .get_attr(file.ino)
        .expect("active open handle keeps attr visible");
    dirty_attr.size += 7;
    dirty_attr.committed_size = dirty_attr.size;
    dirty_attr.touch_mtime();

    pg.flush_regular_file_overlay_slices_with_attr(file.ino, &[], Some(&dirty_attr))
        .expect("dirty attr flush after active foreign unlink");

    assert_eq!(
        pg.get_attr(file.ino).expect("attr after dirty flush").size,
        dirty_attr.size
    );
}

#[test]
fn active_open_handle_does_not_hide_foreign_content_publish() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = create_published_small_file(&pg, ROOT_INO, b"publish-target.txt", 77_211);
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("ack published setup");
    pg.note_active_open_inode(file.ino);

    let mut remote_attr = pg.get_attr(file.ino).expect("load local attr");
    remote_attr.size = 512;
    remote_attr.committed_size = 512;
    remote_attr.content_epoch = remote_attr.content_epoch.saturating_add(1);
    remote_attr.committed_content_epoch = remote_attr.content_epoch;
    remote_attr.mtime = remote_attr.mtime.saturating_add(1);
    remote_attr.ctime = remote_attr.ctime.saturating_add(1);

    let remote_payload = PayloadRef::new_partial(77_212, 512);
    let remote_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: vec![(
            ChunkId(0),
            vec![SliceRecord {
                slice_id: SliceId(0),
                order: SliceOrder(0),
                range: SliceRange::new(0, 512).expect("remote publish range"),
                payload: Some(remote_payload),
                payload_state: PayloadRefState::Published,
            }],
        )],
    };

    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay conflicts");
    apply_foreign_batch(
        &pg,
        &[MetaEvent::SetAttr { attr: remote_attr }, remote_publish],
        &overlay,
        &HashSet::new(),
    )
    .expect("apply foreign publish");

    let applied = pg.get_attr(file.ino).expect("load applied attr");
    assert_eq!(applied.size, 512);
    assert_eq!(applied.committed_size, 512);
}

#[test]
fn foreign_rename_replace_during_local_append_removes_source_dentry() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let source = create_published_small_file(&pg, ROOT_INO, b"slot-3.txt", 77_112);
    let target = create_published_small_file(&pg, ROOT_INO, b"slot-3-renamed.txt", 77_113);
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("ack published setup");

    set_file_state(&pg, source.ino, 227, 2);
    let local_tail = PayloadRef::new_partial(77_114, 163);
    pg.stage_payload_slice(source.ino, 1, &local_tail)
        .expect("stage local append overlay");
    let local_append_start = pg.flushed_event_seq.load(Ordering::SeqCst);
    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay conflicts");
    assert!(overlay.block_inodes.contains(&source.ino));
    assert!(pg.lookup(ROOT_INO, b"slot-3.txt").is_ok());

    let rename_replace = MetaEvent::RenameEntry {
        parent: ROOT_INO,
        name: b"slot-3.txt".to_vec(),
        new_parent: ROOT_INO,
        new_name: b"slot-3-renamed.txt".to_vec(),
        entry: DirEntryValue {
            ino: source.ino,
            kind: FileType::RegularFile,
        },
        displaced_set_attr: Box::new(None),
        displaced_remove_attr_ino: Some(target.ino),
        moved_dir_attr: Box::new(None),
        old_parent_attr: Box::new(None),
        new_parent_attr: Box::new(None),
    };

    apply_foreign_batch(&pg, &[rename_replace], &overlay, &HashSet::new())
        .expect("apply foreign rename replace");

    assert!(
        matches!(
            pg.lookup(ROOT_INO, b"slot-3.txt"),
            Err(MetaError::EntryNotFound { .. })
        ),
        "foreign rename/replace must remove the old source path even with local append state"
    );
    let renamed = pg
        .lookup(ROOT_INO, b"slot-3-renamed.txt")
        .expect("lookup renamed target");
    assert_eq!(renamed.ino, source.ino);
    assert!(pg.get_attr(target.ino).is_err());

    mark_overlay_objects_uploaded(&pg, source.ino, 2, &[local_tail.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(source.ino, 2)
            .expect("publish local append"),
        "local append publish should still succeed by inode after source rename"
    );
    let local_append_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let local_events = pg
        .local
        .read_events_range(local_append_start, local_append_end)
        .expect("read local append events");
    let projected_self_batch = RemoteApplyCoordinator::project_remote_events(&local_events);
    acknowledge_local_prefix_from_self_batch(&pg, &projected_self_batch)
        .expect("ack local append self batch");

    assert!(
        matches!(
            pg.lookup(ROOT_INO, b"slot-3.txt"),
            Err(MetaError::EntryNotFound { .. })
        ),
        "self-ack of the local append must not resurrect the renamed source path"
    );
    let renamed = pg
        .lookup(ROOT_INO, b"slot-3-renamed.txt")
        .expect("lookup renamed target after self-ack");
    assert_eq!(renamed.ino, source.ino);
}

#[test]
fn foreign_unlink_during_local_uploading_preserves_writer_dentry() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = create_published_small_file(&pg, ROOT_INO, b"uploading-target.txt", 77_014);
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("ack published setup");

    set_file_state(&pg, file.ino, 64, 2);
    let local_payload = PayloadRef::new_partial(77_015, 64);
    pg.stage_payload_slice(file.ino, 0, &local_payload)
        .expect("stage active local upload overlay");
    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay conflicts");
    assert!(overlay.block_inodes.contains(&file.ino));
    assert!(pg.lookup(ROOT_INO, b"uploading-target.txt").is_ok());

    let batch = [
        MetaEvent::RemoveEntry {
            parent: ROOT_INO,
            name: b"uploading-target.txt".to_vec(),
        },
        MetaEvent::RemoveAttr { ino: file.ino },
    ];
    let current_regular_file_conflicts = RemoteApplyCoordinator::new(&pg.local)
        .current_regular_file_overlay_conflicts_for_batch(&batch)
        .expect("collect current regular-file conflicts");
    assert!(
        current_regular_file_conflicts
            .dentry_keys
            .contains(&encode_dentry_key(ROOT_INO, b"uploading-target.txt")),
        "active writer-local uploads must keep the serving dentry private"
    );

    apply_foreign_batch(&pg, &batch, &overlay, &HashSet::new()).expect("apply foreign unlink");

    assert!(
        pg.lookup(ROOT_INO, b"uploading-target.txt").is_ok(),
        "foreign unlink must not remove an active writer-local uploading path"
    );
    let local_attr = pg.get_attr(file.ino).expect("local attr after unlink");
    assert_eq!(local_attr.upload_state, UploadState::Ready);
    assert_eq!(
        lookup_first_object_id(&pg, file.ino)
            .expect("lookup local payload")
            .expect("local payload remains visible"),
        local_payload.object_id
    );
}

#[test]
fn foreign_unlink_during_unpublished_local_uploading_preserves_writer_dentry() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(ROOT_INO, b"new-uploading-target.txt", 0, 0, 0o644)
        .expect("create unpublished local file");
    set_file_state(&pg, file.ino, 64, 1);
    let local_payload = PayloadRef::new_partial(77_016, 64);
    pg.stage_payload_slice(file.ino, 0, &local_payload)
        .expect("stage unpublished local upload overlay");
    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay conflicts");
    assert!(overlay.block_inodes.contains(&file.ino));
    assert!(pg.lookup(ROOT_INO, b"new-uploading-target.txt").is_ok());

    let batch = [MetaEvent::RemoveEntry {
        parent: ROOT_INO,
        name: b"new-uploading-target.txt".to_vec(),
    }];
    let current_regular_file_conflicts = RemoteApplyCoordinator::new(&pg.local)
        .current_regular_file_overlay_conflicts_for_batch(&batch)
        .expect("collect current regular-file conflicts");
    assert!(
        current_regular_file_conflicts
            .dentry_keys
            .contains(&encode_dentry_key(ROOT_INO, b"new-uploading-target.txt")),
        "unpublished writer-local uploads must keep the serving dentry private"
    );

    apply_foreign_batch(&pg, &batch, &overlay, &HashSet::new()).expect("apply foreign unlink");

    assert!(
        pg.lookup(ROOT_INO, b"new-uploading-target.txt").is_ok(),
        "foreign unlink must not remove an unpublished writer-local uploading path"
    );
}

#[test]
fn recent_flush_dentry_reconcile_applies_deferred_foreign_base_entry() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    // Acknowledgement can release a published file, never a private empty draft.
    let local_file = create_published_small_file(&pg, ROOT_INO, b"slot.txt", 91_100);
    let local_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("local end");
    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay conflicts");
    let slot_key = encode_dentry_key(ROOT_INO, b"slot.txt");
    assert!(
        overlay.dentry_keys.contains(&slot_key),
        "local create should protect the serving dentry key"
    );

    let remote_ino = 77_017;
    let mut remote_attr = InodeAttr::new_file(remote_ino, ROOT_INO, 0, 0, 0o644);
    remote_attr.size = 1;
    remote_attr.committed_size = 1;
    remote_attr.content_epoch = 1;
    remote_attr.committed_content_epoch = 1;
    let remote_entry = DirEntryValue {
        ino: remote_ino,
        kind: FileType::RegularFile,
    };
    let remote_batch = [
        MetaEvent::SetAttr {
            attr: remote_attr.clone(),
        },
        MetaEvent::AddEntry {
            parent: ROOT_INO,
            name: b"slot.txt".to_vec(),
            entry: remote_entry,
        },
    ];

    apply_foreign_batch(&pg, &remote_batch, &overlay, &HashSet::new())
        .expect("apply deferred foreign dentry");
    assert_eq!(
        pg.lookup(ROOT_INO, b"slot.txt")
            .expect("local slot still visible")
            .ino,
        local_file.ino,
        "conflicting foreign AddEntry must not replace the local serving key yet"
    );

    pg.local_journal()
        .persist_flushed_event_seq(local_end)
        .expect("ack local create");
    let overlay_after_ack = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay after ack");
    assert!(
        !overlay_after_ack.dentry_keys.contains(&slot_key),
        "the local dentry key should be safe to reconcile after self-ack"
    );

    assert!(
        RemoteApplyCoordinator::new(&pg.local)
            .reconcile_serving_dentries_from_base_with_overlay(
                &HashSet::from([slot_key]),
                &overlay_after_ack,
            )
            .expect("reconcile deferred dentry"),
        "deferred base dentry should be replayed into serving"
    );
    assert_eq!(
        pg.lookup(ROOT_INO, b"slot.txt")
            .expect("remote slot visible after reconcile")
            .ino,
        remote_ino
    );
}

#[test]
fn dentry_reconcile_preserves_unpublished_local_payload_after_self_ack() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let local_start = pg.flushed_event_seq.load(Ordering::SeqCst);
    let local_file = pg
        .create_file(ROOT_INO, b"pending-local-payload.bin", 0, 0, 0o644)
        .expect("create local file");
    pg.create_dir(ROOT_INO, b"self-ack-anchor", 0, 0, 0o755)
        .expect("create visible self-ack anchor");
    let key = encode_dentry_key(ROOT_INO, b"pending-local-payload.bin");
    let create_end = pg
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("create event end");
    let local_events = pg
        .local
        .read_events_range(local_start, create_end)
        .expect("read create events");
    let local_projection = RemoteApplyCoordinator::project_local_batch(&local_events);
    assert!(
        !local_projection.events.iter().any(
            |event| matches!(event, MetaEvent::AddEntry { entry, .. } if entry.ino == local_file.ino)
        ),
        "self-ack before publication must filter the draft AddEntry"
    );
    apply_visible_self_batch(&pg, &local_projection.events)
        .expect("apply filtered pre-publication self batch");
    acknowledge_local_prefix_from_self_batch(&pg, &local_projection.events)
        .expect("ack pre-publication local prefix");
    assert_eq!(
        pg.flushed_event_seq.load(Ordering::SeqCst),
        create_end,
        "self-ack should retire the local-only namespace prefix"
    );

    set_file_state(&pg, local_file.ino, 4096, 1);
    pg.stage_payload_slice(local_file.ino, 0, &PayloadRef::new_partial(91_101, 4096))
        .expect("stage local-only payload");

    let overlay_after_ack = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay after ack");
    assert!(
        !overlay_after_ack.dentry_keys.contains(&key),
        "self-ack should clear the flushed dentry key from the local event overlay"
    );
    assert!(
        RemoteApplyCoordinator::new(&pg.local)
            .local_regular_file_state_needs_foreign_protection(local_file.ino)
            .expect("check unpublished inode protection"),
        "the staged local payload should remain protected until publication"
    );

    assert!(
        !RemoteApplyCoordinator::new(&pg.local)
            .reconcile_serving_dentries_from_base_with_overlay(
                &HashSet::from([key.clone()]),
                &overlay_after_ack,
            )
            .expect("reconcile dentry"),
        "reconcile should leave a locally protected dentry untouched"
    );
    assert_eq!(
        pg.lookup(ROOT_INO, b"pending-local-payload.bin")
            .expect("unpublished local file must remain visible")
            .ino,
        local_file.ino,
        "dentry reconcile must preserve the name while its local payload is unpublished"
    );

    mark_overlay_objects_uploaded(&pg, local_file.ino, 1, &[91_101]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(local_file.ino, 1)
            .expect("publish local payload"),
        "uploaded local payload should publish"
    );
    let publish_end = pg
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("publish event end");
    let publish_events = pg
        .local
        .read_events_range(create_end, publish_end)
        .expect("read publish events");
    let publish_projection = RemoteApplyCoordinator::project_local_batch(&publish_events);
    assert!(
        publish_projection.events.iter().any(
            |event| matches!(event, MetaEvent::AddEntry { entry, .. } if entry.ino == local_file.ino)
        ),
        "publication must project an AddEntry for the retained local binding"
    );
    apply_visible_self_batch(&pg, &publish_projection.events).expect("apply published self batch");
    acknowledge_local_prefix_from_self_batch(&pg, &publish_projection.events)
        .expect("ack published self batch");
    assert_eq!(
        pg.flushed_event_seq.load(Ordering::SeqCst),
        publish_end,
        "published self-ack should advance through the publication events"
    );
    assert!(
        !pg.local_journal()
            .local_overlay_conflicts()
            .expect("overlay after publication")
            .dentry_keys
            .contains(&key),
        "published binding should no longer depend on the local event overlay"
    );
    assert_eq!(
        pg.lookup(ROOT_INO, b"pending-local-payload.bin")
            .expect("name retained after payload publication")
            .ino,
        local_file.ino,
        "published local name should remain visible after self-ack"
    );

    let overlay_after_publish = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay after publish");
    assert!(
        RemoteApplyCoordinator::new(&pg.local)
            .reconcile_serving_dentries_from_base_with_overlay(
                &HashSet::from([key]),
                &overlay_after_publish,
            )
            .expect("reconcile published dentry"),
        "deferred reconciliation should apply the now-published base binding"
    );
    assert_eq!(
        pg.lookup(ROOT_INO, b"pending-local-payload.bin")
            .expect("published base dentry should remain visible")
            .ino,
        local_file.ino,
        "reconciliation after publication must retain the current name"
    );
}

#[test]
fn foreign_unready_add_entry_does_not_hide_visible_local_regular_file() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let local_file = create_published_small_file(&pg, ROOT_INO, b"slot.txt", 77_018);
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("ack published setup");

    let remote_ino = 77_019;
    let mut remote_attr = InodeAttr::new_file(remote_ino, ROOT_INO, 0, 0, 0o644);
    remote_attr.size = 227;
    remote_attr.content_epoch = 1;
    remote_attr.upload_state = UploadState::Updating;
    let remote_entry = DirEntryValue {
        ino: remote_ino,
        kind: FileType::RegularFile,
    };
    let remote_batch = [
        MetaEvent::SetAttr {
            attr: remote_attr.clone(),
        },
        MetaEvent::AddEntry {
            parent: ROOT_INO,
            name: b"slot.txt".to_vec(),
            entry: remote_entry,
        },
    ];

    let (_changed, protected_overlay) = apply_foreign_batch(
        &pg,
        &remote_batch,
        &OverlayConflictSets::default(),
        &HashSet::new(),
    )
    .expect("apply unready foreign add entry");
    assert!(
        protected_overlay
            .dentry_keys
            .contains(&encode_dentry_key(ROOT_INO, b"slot.txt")),
        "unready foreign regular-file dentry must be deferred until publish"
    );
    assert_eq!(
        pg.lookup(ROOT_INO, b"slot.txt")
            .expect("local slot remains visible")
            .ino,
        local_file.ino,
        "an unready foreign AddEntry must not hide the current serving source path"
    );
}

#[test]
fn foreign_unready_add_entry_without_local_slot_becomes_visible_for_zero_convergence() {
    let remote_ino = 77_020;
    let mut remote_attr = InodeAttr::new_file(remote_ino, ROOT_INO, 0, 0, 0o644);
    remote_attr.upload_state = UploadState::Updating;
    let remote_entry = DirEntryValue {
        ino: remote_ino,
        kind: FileType::RegularFile,
    };
    let remote_batch = [
        MetaEvent::SetAttr {
            attr: remote_attr.clone(),
        },
        MetaEvent::AddEntry {
            parent: ROOT_INO,
            name: b"remote-draft.txt".to_vec(),
            entry: remote_entry,
        },
    ];

    let (_overlay_dir, overlay_pg) = temp_pg_engine_for_unit();
    let (_changed, protected_overlay) = apply_foreign_batch(
        &overlay_pg,
        &remote_batch,
        &OverlayConflictSets::default(),
        &HashSet::new(),
    )
    .expect("apply unready foreign add entry without local slot");
    assert!(
        !protected_overlay
            .dentry_keys
            .contains(&encode_dentry_key(ROOT_INO, b"remote-draft.txt")),
        "new unready remote dentry should not be deferred when no local serving path exists"
    );

    let (_dir, pg) = temp_pg_engine_for_unit();
    apply_decoded_foreign_batches_locked(
        &pg,
        vec![DecodedReplayBatch {
            batch_version: 9,
            events: remote_batch.to_vec(),
            is_self_batch: false,
        }],
        None,
        0,
    )
    .expect("apply full decoded replay");
    assert_eq!(
        pg.lookup(ROOT_INO, b"remote-draft.txt")
            .expect("remote draft should be visible")
            .ino,
        remote_ino
    );
}

#[test]
fn foreign_base_publish_preserves_unflushed_local_overlay_payload() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = create_published_small_file(&pg, ROOT_INO, b"payload.txt", 77_020);
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("ack published setup");

    set_file_state(&pg, file.ino, 64, 2);
    let local_payload = PayloadRef::new_partial(77_021, 64);
    pg.stage_payload_slice(file.ino, 0, &local_payload)
        .expect("stage local payload");
    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay conflicts");
    assert!(overlay.block_inodes.contains(&file.ino));

    let remote_payload = PayloadRef::new_partial(77_022, 64);
    let mut remote_slice = SliceRecord::new(
        SliceId(0),
        SliceOrder(0),
        SliceRange::new(0, 64).expect("remote slice range"),
        remote_payload,
    );
    remote_slice.payload_state = PayloadRefState::Published;
    apply_foreign_batch(
        &pg,
        &[MetaEvent::PublishRegularFileBaseSlices {
            ino: file.ino,
            chunk_slices: vec![(ChunkId(0), vec![remote_slice])],
        }],
        &overlay,
        &HashSet::new(),
    )
    .expect("apply foreign publish");

    let object_ids: Vec<_> = pg
        .lookup_regular_file_slices(file.ino, 0, 64)
        .expect("lookup local payload")
        .into_iter()
        .filter_map(|span| span.payload.map(|payload| payload.object_id))
        .collect();
    assert_eq!(
        object_ids,
        vec![local_payload.object_id],
        "unflushed local payload must remain visible over a conflicting remote publish"
    );
}

#[test]
fn decoded_replay_coalesces_regular_file_serving_reconciliation() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let first = create_published_small_file(&pg, ROOT_INO, b"first.bin", 77_023);
    let second = create_published_small_file(&pg, ROOT_INO, b"second.bin", 77_024);
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("ack published setup");

    let mut first_remote = pg.get_attr(first.ino).expect("first attr");
    first_remote.size = 128;
    first_remote.committed_size = 128;
    first_remote.content_epoch = 2;
    first_remote.committed_content_epoch = 2;
    first_remote.mtime = first_remote.mtime.saturating_add(1);
    first_remote.ctime = first_remote.ctime.saturating_add(1);

    let mut second_remote = pg.get_attr(second.ino).expect("second attr");
    second_remote.size = 256;
    second_remote.committed_size = 256;
    second_remote.content_epoch = 2;
    second_remote.committed_content_epoch = 2;
    second_remote.mtime = second_remote.mtime.saturating_add(1);
    second_remote.ctime = second_remote.ctime.saturating_add(1);

    RedbMetaEngine::reset_regular_file_serving_reconcile_call_count_for_test();
    let changed = apply_decoded_foreign_batches_locked(
        &pg,
        vec![
            DecodedReplayBatch {
                batch_version: 1,
                events: vec![MetaEvent::SetAttr { attr: first_remote }],
                is_self_batch: false,
            },
            DecodedReplayBatch {
                batch_version: 2,
                events: vec![MetaEvent::SetAttr {
                    attr: second_remote,
                }],
                is_self_batch: false,
            },
        ],
        None,
        0,
    )
    .expect("apply decoded replay batches");

    assert!(changed, "replay should report applied metadata changes");
    assert_eq!(
        RedbMetaEngine::regular_file_serving_reconcile_call_count_for_test(),
        1,
        "regular-file serving reconciliation should be coalesced for the replay pass"
    );
    assert_eq!(pg.local_version.load(Ordering::SeqCst), 2);
    assert_eq!(pg.get_attr(first.ino).expect("first after").size, 128);
    assert_eq!(pg.get_attr(second.ino).expect("second after").size, 256);
}

#[test]
fn protected_attr_merge_accepts_newer_remote_shrink_epoch() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = create_published_small_file(&pg, ROOT_INO, b"protected-shrink.txt", 77_030);
    let mut current = pg.get_attr(file.ino).expect("load local attr");
    current.size = 2 * 1024 * 1024;
    current.committed_size = current.size;
    current.content_epoch = 5;
    current.committed_content_epoch = 5;
    current.upload_state = UploadState::Ready;
    pg.set_attr(&current).expect("seed local protected attr");

    let mut remote = current.clone();
    remote.size = 1024 * 1024;
    remote.committed_size = remote.size;
    remote.content_epoch = 6;
    remote.committed_content_epoch = 6;
    remote.mtime = remote.mtime.saturating_add(1);
    remote.ctime = remote.ctime.saturating_add(1);

    let (changed, _) = apply_foreign_batch(
        &pg,
        &[MetaEvent::SetAttr { attr: remote }],
        &OverlayConflictSets::default(),
        &HashSet::from([file.ino]),
    )
    .expect("apply newer remote shrink");
    assert!(
        changed,
        "a protected attribute merge must report a serving-state change"
    );

    let applied = pg.get_attr(file.ino).expect("load applied attr");
    assert_eq!(
        applied.size,
        1024 * 1024,
        "newer remote content epoch must be allowed to shrink a protected inode"
    );
    assert_eq!(applied.content_epoch, 6);
    assert_eq!(applied.committed_content_epoch, 6);
}

#[test]
fn visible_self_rename_reports_serving_reconciliation_change() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = create_published_small_file(&pg, ROOT_INO, b"self-old.txt", 77_031);
    let rename = MetaEvent::RenameEntry {
        parent: ROOT_INO,
        name: b"self-old.txt".to_vec(),
        new_parent: ROOT_INO,
        new_name: b"self-new.txt".to_vec(),
        entry: DirEntryValue {
            ino: file.ino,
            kind: FileType::RegularFile,
        },
        displaced_set_attr: Box::new(None),
        displaced_remove_attr_ino: None,
        moved_dir_attr: Box::new(None),
        old_parent_attr: Box::new(None),
        new_parent_attr: Box::new(None),
    };

    assert!(
        apply_visible_self_batch(&pg, &[rename]).expect("apply visible self rename"),
        "a self rename must report its serving reconciliation"
    );
    assert!(pg.lookup(ROOT_INO, b"self-old.txt").is_err());
    assert_eq!(
        pg.lookup(ROOT_INO, b"self-new.txt")
            .expect("lookup self rename destination")
            .ino,
        file.ino
    );
}

fn journaled_invalidation_intents(pg: &PgMetaEngine) -> Vec<crate::coherence::InvalidationIntent> {
    use crate::engine::MetaReplication;
    pg.local
        .take_invalidation_batches()
        .into_iter()
        .flat_map(|batch| batch.intents)
        .collect()
}

#[test]
fn visible_self_publish_does_not_journal_invalidation_for_local_state() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = create_published_small_file(&pg, ROOT_INO, b"self-echo.bin", 77_041);
    let attr = pg.get_attr(file.ino).expect("load published attr");
    let publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: vec![(
            ChunkId(0),
            vec![SliceRecord {
                slice_id: SliceId(0),
                order: SliceOrder(0),
                range: SliceRange::new(0, 64).expect("published payload range"),
                payload: Some(PayloadRef::new_partial(77_041, 64)),
                payload_state: PayloadRefState::Published,
            }],
        )],
    };
    journaled_invalidation_intents(&pg);

    apply_visible_self_batch(
        &pg,
        &[
            MetaEvent::AddEntry {
                parent: ROOT_INO,
                name: b"self-echo.bin".to_vec(),
                entry: DirEntryValue {
                    ino: file.ino,
                    kind: FileType::RegularFile,
                },
            },
            MetaEvent::SetAttr { attr },
            publish,
        ],
    )
    .expect("apply visible self publish");

    let intents = journaled_invalidation_intents(&pg);
    assert!(
        intents.is_empty(),
        "an acknowledged self publish must not invalidate the mount's own cache: {intents:?}"
    );
}

#[test]
fn visible_self_unlink_does_not_journal_invalidation_for_removed_inode() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = create_published_small_file(&pg, ROOT_INO, b"self-unlinked.bin", 77_042);
    pg.unlink(ROOT_INO, b"self-unlinked.bin")
        .expect("unlink published file locally");
    journaled_invalidation_intents(&pg);

    apply_visible_self_batch(
        &pg,
        &[
            MetaEvent::RemoveEntry {
                parent: ROOT_INO,
                name: b"self-unlinked.bin".to_vec(),
            },
            MetaEvent::RemoveRegularFileGraph { ino: file.ino },
            MetaEvent::RemoveAttr { ino: file.ino },
        ],
    )
    .expect("apply visible self unlink");

    let intents = journaled_invalidation_intents(&pg);
    assert!(
        intents.is_empty(),
        "an acknowledged self unlink must not re-announce the removed inode: {intents:?}"
    );
}

#[test]
fn visible_self_rename_still_journals_serving_namespace_reconciliation() {
    use crate::coherence::InvalidationIntent;

    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = create_published_small_file(&pg, ROOT_INO, b"self-from.txt", 77_043);
    journaled_invalidation_intents(&pg);
    let rename = MetaEvent::RenameEntry {
        parent: ROOT_INO,
        name: b"self-from.txt".to_vec(),
        new_parent: ROOT_INO,
        new_name: b"self-to.txt".to_vec(),
        entry: DirEntryValue {
            ino: file.ino,
            kind: FileType::RegularFile,
        },
        displaced_set_attr: Box::new(None),
        displaced_remove_attr_ino: None,
        moved_dir_attr: Box::new(None),
        old_parent_attr: Box::new(None),
        new_parent_attr: Box::new(None),
    };

    assert!(apply_visible_self_batch(&pg, &[rename]).expect("apply visible self rename"));

    let intents = journaled_invalidation_intents(&pg);
    for name in [b"self-from.txt".as_slice(), b"self-to.txt".as_slice()] {
        assert!(
            intents.iter().any(|intent| matches!(
                intent,
                InvalidationIntent::Entry { parent, name: entry_name, .. }
                    if *parent == ROOT_INO && entry_name.as_slice() == name
            )),
            "serving rename reconciliation must still invalidate {:?}: {intents:?}",
            String::from_utf8_lossy(name)
        );
    }
}

#[test]
fn visible_self_directory_rename_invalidates_descendants_at_their_historical_path() {
    use crate::coherence::InvalidationIntent;

    let (_dir, pg) = temp_pg_engine_for_unit();
    let dir = pg
        .create_dir(ROOT_INO, b"dir-from", 0, 0, 0o755)
        .expect("create directory");
    pg.create_dir(dir.ino, b"child", 0, 0, 0o755)
        .expect("create child");
    journaled_invalidation_intents(&pg);
    let rename = MetaEvent::RenameEntry {
        parent: ROOT_INO,
        name: b"dir-from".to_vec(),
        new_parent: ROOT_INO,
        new_name: b"dir-to".to_vec(),
        entry: DirEntryValue {
            ino: dir.ino,
            kind: FileType::Directory,
        },
        displaced_set_attr: Box::new(None),
        displaced_remove_attr_ino: None,
        moved_dir_attr: Box::new(None),
        old_parent_attr: Box::new(None),
        new_parent_attr: Box::new(None),
    };

    assert!(apply_visible_self_batch(&pg, &[rename]).expect("apply visible self rename"));

    let intents = journaled_invalidation_intents(&pg);
    let historical = Some(vec![b"dir-from".to_vec()]);
    assert!(
        intents.iter().any(|intent| matches!(
            intent,
            InvalidationIntent::Entry { parent, name, ancestors, .. }
                if *parent == dir.ino && name.as_slice() == b"child" && *ancestors == historical
        )),
        "descendants must be invalidated at the path the kernel cached: {intents:?}"
    );
}

#[test]
fn protected_attr_merge_preserves_larger_size_for_newer_remote_payload_publish() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = create_published_small_file(&pg, ROOT_INO, b"protected-newer-write.txt", 77_035);
    let mut current = pg.get_attr(file.ino).expect("load local attr");
    current.size = 3_146_061;
    current.committed_size = current.size;
    current.content_epoch = 5;
    current.committed_content_epoch = 5;
    current.upload_state = UploadState::Ready;
    pg.set_attr(&current).expect("seed local protected attr");

    let mut remote = current.clone();
    remote.size = 3_145_926;
    remote.committed_size = remote.size;
    remote.content_epoch = 6;
    remote.committed_content_epoch = 6;
    remote.mtime = remote.mtime.saturating_add(1);
    remote.ctime = remote.ctime.saturating_add(1);

    let remote_tail = PayloadRef::new_partial(77_036, 26);
    let remote_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: vec![(
            ChunkId(0),
            vec![SliceRecord {
                slice_id: SliceId(0),
                order: SliceOrder(0),
                range: SliceRange::new(
                    3_145_900 % DEFAULT_CHUNK_SIZE,
                    (3_145_900 % DEFAULT_CHUNK_SIZE) + 26,
                )
                .expect("remote tail range"),
                payload: Some(remote_tail),
                payload_state: PayloadRefState::Published,
            }],
        )],
    };

    apply_foreign_batch(
        &pg,
        &[MetaEvent::SetAttr { attr: remote }, remote_publish],
        &OverlayConflictSets::default(),
        &HashSet::from([file.ino]),
    )
    .expect("apply newer remote write publish");

    let applied = pg.get_attr(file.ino).expect("load applied attr");
    assert_eq!(
        applied.size, current.size,
        "a newer remote write publish must not shrink a protected larger logical EOF"
    );
    assert_eq!(applied.content_epoch, 6);
    assert_eq!(applied.committed_content_epoch, 6);
}

#[test]
fn protected_foreign_publish_does_not_get_replaced_by_aux_replay() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = create_published_small_file(&pg, ROOT_INO, b"protected-aux-publish.txt", 77_040);
    let mut attr = pg.get_attr(file.ino).expect("load local attr");
    attr.content_epoch = 3;
    attr.committed_content_epoch = 3;
    attr.size = (3 * u64::from(DEFAULT_BLOCK_SIZE)) + 4096;
    attr.committed_size = attr.size;
    attr.upload_state = UploadState::Ready;
    pg.set_attr(&attr).expect("seed local protected attr");

    let local_tail = PayloadRef::new_partial(77_041, 4096);
    pg.stage_payload_slice(file.ino, 3, &local_tail)
        .expect("stage local tail");
    mark_overlay_objects_uploaded(&pg, file.ino, 3, &[local_tail.object_id]);
    assert!(
        pg.local
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 3)
            .expect("publish local tail")
    );

    let remote_middle = PayloadRef::new_partial(77_042, 4096);
    let remote_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: fixture_payload_slices(2, Some(&remote_middle), PayloadRefState::Published)
            .expect("remote middle slices"),
    };
    apply_foreign_batch(
        &pg,
        &[remote_publish],
        &OverlayConflictSets::default(),
        &HashSet::from([file.ino]),
    )
    .expect("apply protected foreign publish");

    let object_ids: Vec<_> = pg
        .lookup_regular_file_slices(file.ino, 0, (4 * u64::from(DEFAULT_BLOCK_SIZE)) + 4096)
        .expect("lookup merged protected base graph")
        .into_iter()
        .filter_map(|span| span.payload.map(|payload| payload.object_id))
        .collect();
    assert_eq!(
        object_ids,
        vec![77_040, remote_middle.object_id, local_tail.object_id],
        "protected base merge must not be overwritten by aux replacement in the same foreign batch"
    );
}

#[test]
fn protected_foreign_publish_can_clear_committed_serving_overlay() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = create_published_small_file(&pg, ROOT_INO, b"protected-serving-overlay.txt", 77_050);
    let mut attr = pg.get_attr(file.ino).expect("load local attr");
    attr.size = 2 * u64::from(DEFAULT_BLOCK_SIZE);
    attr.committed_size = attr.size;
    attr.content_epoch = 3;
    attr.committed_content_epoch = 3;
    attr.upload_state = UploadState::Ready;
    pg.set_attr(&attr).expect("seed committed attr");
    pg.stage_payload_tombstone(file.ino, 1)
        .expect("stage stale serving tombstone");
    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay conflicts");
    assert!(overlay.block_inodes.contains(&file.ino));

    let remote_tail = PayloadRef::new_partial(77_051, DEFAULT_BLOCK_SIZE);
    let remote_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: fixture_payload_slices(1, Some(&remote_tail), PayloadRefState::Published)
            .expect("remote tail slices"),
    };
    let (changed, _) =
        apply_foreign_batch(&pg, &[remote_publish], &overlay, &HashSet::from([file.ino]))
            .expect("apply protected foreign publish");
    assert!(
        changed,
        "protected publish-only batches that update serving metadata must wake VFS invalidation"
    );

    let object_ids: Vec<_> = pg
        .lookup_regular_file_slices(file.ino, 0, 2 * u64::from(DEFAULT_BLOCK_SIZE))
        .expect("lookup merged protected graph")
        .into_iter()
        .filter_map(|span| span.payload.map(|payload| payload.object_id))
        .collect();
    assert_eq!(
        object_ids,
        vec![77_050, remote_tail.object_id],
        "a committed serving overlay must not keep hiding a protected base payload merge"
    );
}

#[test]
fn attr_only_foreign_batch_must_not_regress_published_file_content_state() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = create_published_small_file(&pg, ROOT_INO, b"attr-only-regression.txt", 77_052);
    let start = pg.flushed_event_seq.load(Ordering::SeqCst);
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let local_events = pg
        .local
        .read_events_range(start, end)
        .expect("read local events");
    let projected_self_batch = RemoteApplyCoordinator::project_remote_events(&local_events);
    acknowledge_local_prefix_from_self_batch(&pg, &projected_self_batch)
        .expect("ack local seed publish");
    let mut winner_attr = pg.get_attr(file.ino).expect("load winner attr");
    winner_attr.size = u64::from(DEFAULT_BLOCK_SIZE);
    winner_attr.committed_size = u64::from(DEFAULT_BLOCK_SIZE);
    winner_attr.content_epoch = 3;
    winner_attr.committed_content_epoch = 3;
    winner_attr.upload_state = UploadState::Ready;
    let winner_payload = PayloadRef::new_full(77_053, DEFAULT_BLOCK_SIZE);
    let winner_batch = vec![
        MetaEvent::PublishRegularFileBaseSlices {
            ino: file.ino,
            chunk_slices: fixture_payload_slices(
                0,
                Some(&winner_payload),
                PayloadRefState::Published,
            )
            .expect("winner slices"),
        },
        MetaEvent::SetAttr {
            attr: winner_attr.clone(),
        },
    ];
    apply_foreign_batch(
        &pg,
        &winner_batch,
        &OverlayConflictSets::default(),
        &HashSet::new(),
    )
    .expect("apply winner batch");
    assert_eq!(
        lookup_object_ids(&pg, file.ino, winner_attr.size).expect("lookup winner object ids"),
        vec![winner_payload.object_id],
        "setup should expose the winner payload before the attr-only batch"
    );

    let mut stale_attr = winner_attr.clone();
    stale_attr.size = 0;
    stale_attr.committed_size = 0;
    stale_attr.content_epoch = 1;
    stale_attr.committed_content_epoch = 1;
    stale_attr.mtime = winner_attr.mtime.saturating_add(1);
    stale_attr.ctime = stale_attr.mtime;
    apply_foreign_batch(
        &pg,
        &[MetaEvent::SetAttr { attr: stale_attr }],
        &OverlayConflictSets::default(),
        &HashSet::new(),
    )
    .expect("apply attr-only stale batch");

    let attr = pg.get_attr(file.ino).expect("load final attr");
    assert_eq!(attr.size, u64::from(DEFAULT_BLOCK_SIZE));
    assert_eq!(attr.committed_size, u64::from(DEFAULT_BLOCK_SIZE));
    assert_eq!(attr.content_epoch, 3);
    assert_eq!(attr.committed_content_epoch, 3);
    assert_eq!(
        lookup_object_ids(&pg, file.ino, attr.size).expect("lookup final object ids"),
        vec![winner_payload.object_id],
        "an attr-only batch must not hide the latest published content graph"
    );
}

#[test]
fn attr_only_updating_foreign_batch_must_not_hide_published_file_content_state() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file =
        create_published_small_file(&pg, ROOT_INO, b"attr-only-updating-regression.txt", 77_054);
    let start = pg.flushed_event_seq.load(Ordering::SeqCst);
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let local_events = pg
        .local
        .read_events_range(start, end)
        .expect("read local events");
    let projected_self_batch = RemoteApplyCoordinator::project_remote_events(&local_events);
    acknowledge_local_prefix_from_self_batch(&pg, &projected_self_batch)
        .expect("ack local seed publish");

    let mut winner_attr = pg.get_attr(file.ino).expect("load winner attr");
    winner_attr.size = u64::from(DEFAULT_BLOCK_SIZE);
    winner_attr.committed_size = u64::from(DEFAULT_BLOCK_SIZE);
    winner_attr.content_epoch = 5;
    winner_attr.committed_content_epoch = 5;
    winner_attr.upload_state = UploadState::Ready;
    let winner_payload = PayloadRef::new_full(77_055, DEFAULT_BLOCK_SIZE);
    let winner_batch = vec![
        MetaEvent::PublishRegularFileBaseSlices {
            ino: file.ino,
            chunk_slices: fixture_payload_slices(
                0,
                Some(&winner_payload),
                PayloadRefState::Published,
            )
            .expect("winner slices"),
        },
        MetaEvent::SetAttr {
            attr: winner_attr.clone(),
        },
    ];
    apply_foreign_batch(
        &pg,
        &winner_batch,
        &OverlayConflictSets::default(),
        &HashSet::new(),
    )
    .expect("apply winner batch");
    assert_eq!(
        lookup_object_ids(&pg, file.ino, winner_attr.size).expect("lookup winner object ids"),
        vec![winner_payload.object_id],
        "setup should expose the winner payload before the attr-only Updating batch"
    );
    let base_attr = pg
        .local
        .get_base_attr(file.ino)
        .expect("load base attr")
        .expect("base attr exists");
    assert_eq!(base_attr.size, u64::from(DEFAULT_BLOCK_SIZE));
    assert_eq!(base_attr.upload_state, UploadState::Ready);

    let mut stale_updating_attr = winner_attr.clone();
    stale_updating_attr.size = 0;
    stale_updating_attr.committed_size = 0;
    stale_updating_attr.content_epoch = 3;
    stale_updating_attr.committed_content_epoch = 2;
    stale_updating_attr.upload_state = UploadState::Updating;
    stale_updating_attr.mtime = winner_attr.mtime.saturating_add(1);
    stale_updating_attr.ctime = stale_updating_attr.mtime;
    apply_foreign_batch(
        &pg,
        &[MetaEvent::SetAttr {
            attr: stale_updating_attr,
        }],
        &OverlayConflictSets::default(),
        &HashSet::new(),
    )
    .expect("apply attr-only updating batch");

    let attr = pg.get_attr(file.ino).expect("load final attr");
    assert_eq!(attr.size, u64::from(DEFAULT_BLOCK_SIZE));
    assert_eq!(attr.committed_size, u64::from(DEFAULT_BLOCK_SIZE));
    assert_eq!(attr.content_epoch, 5);
    assert_eq!(attr.committed_content_epoch, 5);
    assert_eq!(attr.upload_state, UploadState::Ready);
    assert_eq!(
        lookup_object_ids(&pg, file.ino, attr.size).expect("lookup final object ids"),
        vec![winner_payload.object_id],
        "a late attr-only Updating batch must not hide the latest published content graph"
    );
}

#[test]
fn newer_attr_only_updating_foreign_batch_preserves_uploading_marker_and_old_content() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = create_published_small_file(&pg, ROOT_INO, b"newer-attr-only-updating.txt", 77_060);
    let start = pg.flushed_event_seq.load(Ordering::SeqCst);
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let local_events = pg
        .local
        .read_events_range(start, end)
        .expect("read local events");
    let projected_self_batch = RemoteApplyCoordinator::project_remote_events(&local_events);
    acknowledge_local_prefix_from_self_batch(&pg, &projected_self_batch)
        .expect("ack local seed publish");

    let mut updating_attr = pg.get_attr(file.ino).expect("load attr");
    updating_attr.content_epoch = updating_attr.content_epoch.saturating_add(1);
    updating_attr.upload_state = UploadState::Updating;
    apply_foreign_batch(
        &pg,
        &[MetaEvent::SetAttr {
            attr: updating_attr.clone(),
        }],
        &OverlayConflictSets::default(),
        &HashSet::new(),
    )
    .expect("apply newer attr-only updating batch");

    let attr = pg.get_attr(file.ino).expect("load final attr");
    assert_eq!(attr.upload_state, UploadState::Updating);
    assert_eq!(attr.content_epoch, updating_attr.content_epoch);
    assert_eq!(
        attr.committed_content_epoch, updating_attr.committed_content_epoch,
        "the committed epoch must remain pinned to the old published content"
    );
    assert_eq!(
        lookup_object_ids(&pg, file.ino, attr.committed_size).expect("lookup object ids"),
        vec![77_060],
        "attr-only Updating must keep serving the previous committed payload"
    );
}

#[test]
fn lifecycle_publish_ready_without_overlay_still_protects_foreign_replay() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(
            ROOT_INO,
            b"publish-ready-lifecycle-protect.txt",
            0,
            0,
            0o644,
        )
        .expect("create file");
    let mut attr = pg.get_attr(file.ino).expect("load attr");
    attr.size = 4096;
    attr.content_epoch = attr.content_epoch.saturating_add(1);
    pg.set_attr(&attr)
        .expect("stage blockless publish-ready attr");

    assert!(
        !pg.local
            .has_local_regular_file_overlay(file.ino)
            .expect("probe regular-file overlay"),
        "setup should rely on lifecycle state, not chunk overlay rows"
    );
    let lifecycle = pg
        .local
        .get_inode_lifecycle(file.ino)
        .expect("load lifecycle")
        .expect("lifecycle should exist");
    assert_eq!(lifecycle.state, InodeLifecycleState::PublishReady);

    assert!(
        RemoteApplyCoordinator::new(&pg.local)
            .local_regular_file_state_needs_foreign_protection(file.ino)
            .expect("probe protection"),
        "publish-ready lifecycle rows represent local publication work even without chunk overlay rows"
    );
}

#[test]
fn stale_local_only_lifecycle_without_overlay_does_not_protect_committed_base_attr() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = create_published_small_file(&pg, ROOT_INO, b"stale-lifecycle-ready.txt", 87);
    let published_attr = pg.get_attr(file.ino).expect("load published attr");

    let mut local_attr = published_attr.clone();
    local_attr.size = local_attr.size.saturating_add(128);
    local_attr.content_epoch = local_attr.content_epoch.saturating_add(1);
    local_attr.upload_state = UploadState::Updating;
    pg.set_attr(&local_attr)
        .expect("stage local attr lifecycle");

    assert_ne!(
        pg.local
            .get_inode_lifecycle(file.ino)
            .expect("load local lifecycle")
            .expect("local lifecycle")
            .state,
        InodeLifecycleState::Published
    );

    pg.local
        .apply_replica_events_to_base(&[MetaEvent::SetAttr {
            attr: published_attr.clone(),
        }])
        .expect("restore committed base attr without refreshing stale lifecycle");
    pg.local
        .apply_replica_serving_state(&[MetaEvent::SetAttr {
            attr: published_attr.clone(),
        }])
        .expect("restore visible attr without refreshing stale lifecycle");

    assert!(
        !pg.local
            .has_local_regular_file_overlay(file.ino)
            .expect("probe overlay"),
        "setup must not have local overlay rows"
    );
    assert_ne!(
        pg.local
            .get_inode_lifecycle(file.ino)
            .expect("load stale lifecycle")
            .expect("stale lifecycle")
            .state,
        InodeLifecycleState::Published,
        "setup should retain a stale unpublished lifecycle row like mounted replay"
    );
    let current_attr = pg.local.get_attr(file.ino).expect("load current attr");
    assert_eq!(current_attr.upload_state, UploadState::Ready);
    assert_eq!(current_attr.size, current_attr.committed_size);
    assert_eq!(
        current_attr.content_epoch,
        current_attr.committed_content_epoch
    );
    assert!(
        !RemoteApplyCoordinator::new(&pg.local)
            .local_regular_file_state_needs_foreign_protection(file.ino)
            .expect("probe protection"),
        "a stale LocalOnly lifecycle row must not protect a Ready committed base attr without overlay"
    );
    let evidence = pg.inode_sync_evidence(file.ino, false).unwrap();
    let row = evidence.lifecycle.unwrap();
    assert_eq!(row.state, InodeLifecycleState::Published);
    assert_eq!(row.local_content_epoch, current_attr.content_epoch);
}

#[test]
fn inode_sync_evidence_follows_live_peer_create_and_update() {
    let (_writer_dir, writer) = temp_pg_engine_for_unit();
    let (_reader_dir, reader) = temp_pg_engine_for_unit();
    let start = writer.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let file = create_published_small_file(&writer, ROOT_INO, b"peer", 87);
    let end = writer.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    apply_projected_remote_range(&writer, &reader, start, end);
    let created = reader.inode_sync_evidence(file.ino, true).unwrap();
    assert!(
        reader
            .local
            .get_inode_lifecycle(file.ino)
            .unwrap()
            .is_none()
    );

    // Simulate an existing recovery row left behind by a previous mount.
    reader.local.rebuild_inode_lifecycle_table().unwrap();
    set_file_state(&writer, file.ino, 64, 2);
    writer
        .stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(88, 64))
        .unwrap();
    mark_overlay_objects_uploaded(&writer, file.ino, 2, &[88]);
    assert!(
        writer
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 2)
            .unwrap()
    );
    apply_projected_remote_range(
        &writer,
        &reader,
        end,
        writer.local.get_counter(NEXT_EVENT_SEQ).unwrap(),
    );
    let updated = reader.inode_sync_evidence(file.ino, true).unwrap();
    assert_eq!(
        reader
            .local
            .get_inode_lifecycle(file.ino)
            .unwrap()
            .unwrap()
            .local_content_epoch,
        1
    );
    for (sample, epoch, id) in [(updated, 2, 88), (created, 1, 87)] {
        assert_eq!(sample.attr.content_epoch, epoch);
        assert!(!sample.metadata_pending && !sample.content_ack_pending);
        assert!(sample.shared_generation.is_some());
        let objects = sample.objects.unwrap();
        assert!(objects.visible.contains(&id));
        assert!(objects.unpublished.is_empty());
        let row = sample.lifecycle.expect("published peer lifecycle");
        assert_eq!(row.state, InodeLifecycleState::Published);
        assert!(row.has_published_base && !row.local_view_differs_from_published());
        assert_eq!(row.local_content_epoch, epoch);
    }
}

#[test]
fn attr_only_lifecycle_overlay_does_not_block_committed_base_payload_replay() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = create_published_small_file(&pg, ROOT_INO, b"attr-only-block-replay.txt", 87);

    let mut local_attr = pg.get_attr(file.ino).expect("load local attr");
    local_attr.size = 8192;
    pg.set_attr(&local_attr).expect("set local attr overlay");

    assert!(
        RemoteApplyCoordinator::new(&pg.local)
            .local_regular_file_state_needs_foreign_protection(file.ino)
            .expect("probe attr protection"),
        "local attr lifecycle must still protect the local attr overlay"
    );
    assert!(
        !pg.local
            .has_local_regular_file_overlay(file.ino)
            .expect("probe block overlay"),
        "setup must not have local chunk overlay rows"
    );

    let overlay = RemoteApplyCoordinator::new(&pg.local)
        .current_regular_file_overlay_conflicts_for_batch(&[MetaEvent::SetAttr {
            attr: local_attr.clone(),
        }])
        .expect("collect overlay conflicts");
    assert!(overlay.attr_inodes.contains(&file.ino));
    assert!(
        !overlay.block_inodes.contains(&file.ino),
        "attr-only lifecycle protection must not protect committed base ranges"
    );

    let remote_payload = PayloadRef::new_full(88, DEFAULT_BLOCK_SIZE);
    let remote_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: fixture_payload_slices(0, Some(&remote_payload), PayloadRefState::Published)
            .expect("remote payload slices"),
    };
    let mut remote_attr = pg.get_attr(file.ino).expect("load remote attr");
    remote_attr.size = 4096;
    remote_attr.committed_size = 4096;
    remote_attr.content_epoch = remote_attr.content_epoch.saturating_add(1);
    remote_attr.committed_content_epoch = remote_attr.content_epoch;
    remote_attr.upload_state = UploadState::Ready;

    apply_foreign_batch(
        &pg,
        &[
            remote_publish,
            MetaEvent::SetAttr {
                attr: remote_attr.clone(),
            },
        ],
        &overlay,
        &HashSet::new(),
    )
    .expect("apply committed payload under local attr overlay");

    assert_eq!(
        lookup_first_object_id(&pg, file.ino).expect("lookup committed payload"),
        Some(remote_payload.object_id),
        "committed payload replay must replace the base graph despite local attr overlay"
    );
    assert_eq!(
        pg.get_attr(file.ino)
            .expect("local attr should remain")
            .size,
        8192,
        "local attr overlay should still mask remote size"
    );
}

#[test]
fn newer_ready_foreign_publish_replaces_protected_committed_base_graph() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(ROOT_INO, b"protected-ready-replace.txt", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&pg, file.ino, 233, 2);
    let local_head = PayloadRef::new_partial(77_060, 233);
    pg.stage_payload_slice(file.ino, 0, &local_head)
        .expect("stage local head");
    mark_overlay_objects_uploaded(&pg, file.ino, 2, &[local_head.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 2)
            .expect("publish local head"),
        "local head publish should succeed"
    );

    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay conflicts");
    assert!(
        overlay.block_inodes.contains(&file.ino),
        "unacknowledged local publish should protect the inode before the remote winner arrives"
    );

    let remote_head = PayloadRef::new_partial(77_061, 229);
    let remote_tail = PayloadRef::new_partial(77_062, 229);
    let remote_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: vec![(
            ChunkId(0),
            vec![
                SliceRecord {
                    slice_id: SliceId(0),
                    order: SliceOrder(0),
                    range: SliceRange::new(0, 229).expect("head range"),
                    payload: Some(remote_head),
                    payload_state: PayloadRefState::Published,
                },
                SliceRecord {
                    slice_id: SliceId(1),
                    order: SliceOrder(1),
                    range: SliceRange::new(229, 458).expect("tail range"),
                    payload: Some(remote_tail),
                    payload_state: PayloadRefState::Published,
                },
            ],
        )],
    };
    let mut remote_attr = pg.get_attr(file.ino).expect("local attr");
    remote_attr.size = 458;
    remote_attr.committed_size = 458;
    remote_attr.content_epoch = 2;
    remote_attr.committed_content_epoch = 2;
    remote_attr.upload_state = UploadState::Ready;
    remote_attr.mtime = remote_attr.mtime.saturating_add(1);
    remote_attr.ctime = remote_attr.ctime.saturating_add(1);

    apply_foreign_batch(
        &pg,
        &[
            remote_publish,
            MetaEvent::SetAttr {
                attr: remote_attr.clone(),
            },
        ],
        &overlay,
        &HashSet::from([file.ino]),
    )
    .expect("apply newer ready foreign publish");

    let spans = pg
        .lookup_regular_file_slices(file.ino, 0, remote_attr.size)
        .expect("lookup merged graph");
    let object_ids = spans
        .iter()
        .filter_map(|span| span.payload.as_ref().map(|payload| payload.object_id))
        .collect::<Vec<_>>();
    assert_eq!(
        object_ids,
        vec![remote_head.object_id, remote_tail.object_id],
        "newer ready remote publish should replace, not splice into, a protected committed base graph"
    );
}

#[test]
fn growing_ready_foreign_publish_replaces_higher_epoch_protected_base_graph() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(ROOT_INO, b"protected-ready-grow.txt", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&pg, file.ino, 235, 1);
    let local_head = PayloadRef::new_partial(77_070, 235);
    pg.stage_payload_slice(file.ino, 0, &local_head)
        .expect("stage local head");
    mark_overlay_objects_uploaded(&pg, file.ino, 1, &[local_head.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish local head"),
        "local head publish should succeed"
    );

    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay conflicts");
    assert!(
        overlay.block_inodes.contains(&file.ino),
        "unacknowledged local publish should protect the inode before the remote growth arrives"
    );

    let remote_head = PayloadRef::new_partial(77_071, 231);
    let remote_tail = PayloadRef::new_partial(77_072, 231);
    let remote_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: vec![(
            ChunkId(0),
            vec![
                SliceRecord {
                    slice_id: SliceId(0),
                    order: SliceOrder(0),
                    range: SliceRange::new(0, 231).expect("head range"),
                    payload: Some(remote_head),
                    payload_state: PayloadRefState::Published,
                },
                SliceRecord {
                    slice_id: SliceId(1),
                    order: SliceOrder(1),
                    range: SliceRange::new(231, 462).expect("tail range"),
                    payload: Some(remote_tail),
                    payload_state: PayloadRefState::Published,
                },
            ],
        )],
    };
    let mut remote_attr = pg.get_attr(file.ino).expect("local attr");
    remote_attr.size = 462;
    remote_attr.committed_size = 462;
    remote_attr.content_epoch = 0;
    remote_attr.committed_content_epoch = 0;
    remote_attr.upload_state = UploadState::Ready;

    apply_foreign_batch(
        &pg,
        &[
            remote_publish,
            MetaEvent::SetAttr {
                attr: remote_attr.clone(),
            },
        ],
        &overlay,
        &HashSet::from([file.ino]),
    )
    .expect("apply growing ready foreign publish");

    let object_ids = pg
        .lookup_regular_file_slices(file.ino, 0, remote_attr.size)
        .expect("lookup merged graph")
        .into_iter()
        .filter_map(|span| span.payload.map(|payload| payload.object_id))
        .collect::<Vec<_>>();
    assert_eq!(
        object_ids,
        vec![remote_head.object_id, remote_tail.object_id],
        "growing ready remote publish should replace, not splice into, a protected committed base graph"
    );
    assert_eq!(
        pg.get_attr(file.ino).expect("load applied attr").size,
        remote_attr.size,
        "serving attr must grow with the authoritative ready foreign publish"
    );
}

#[test]
fn ready_foreign_overwrite_replaces_larger_same_epoch_protected_base_graph() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(ROOT_INO, b"protected-ready-overwrite.txt", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&pg, file.ino, 223, 0);
    let local_head = PayloadRef::new_partial(77_090, 223);
    pg.stage_payload_slice(file.ino, 0, &local_head)
        .expect("stage local head");
    mark_overlay_objects_uploaded(&pg, file.ino, 0, &[local_head.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 0)
            .expect("publish local head"),
        "local head publish should succeed"
    );

    set_file_state(&pg, file.ino, 446, 1);
    let local_tail = PayloadRef::new_partial(77_091, 223);
    pg.stage_payload_slice(file.ino, 223, &local_tail)
        .expect("stage local tail");
    mark_overlay_objects_uploaded(&pg, file.ino, 1, &[local_tail.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish local tail"),
        "local append publish should succeed"
    );

    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay conflicts");
    assert!(
        overlay.block_inodes.contains(&file.ino),
        "unacknowledged local append should protect the inode before the remote overwrite arrives"
    );

    let remote_payload = PayloadRef::new_partial(77_092, 227);
    let remote_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: vec![(
            ChunkId(0),
            vec![SliceRecord {
                slice_id: SliceId(0),
                order: SliceOrder(0),
                range: SliceRange::new(0, 227).expect("remote overwrite range"),
                payload: Some(remote_payload),
                payload_state: PayloadRefState::Published,
            }],
        )],
    };
    let mut remote_attr = pg.get_attr(file.ino).expect("local attr");
    remote_attr.size = 227;
    remote_attr.committed_size = 227;
    remote_attr.content_epoch = 1;
    remote_attr.committed_content_epoch = 1;
    remote_attr.upload_state = UploadState::Ready;
    remote_attr.mtime = remote_attr.mtime.saturating_sub(1);
    remote_attr.ctime = remote_attr.ctime.saturating_sub(1);

    apply_foreign_batch(
        &pg,
        &[
            remote_publish,
            MetaEvent::SetAttr {
                attr: remote_attr.clone(),
            },
        ],
        &overlay,
        &HashSet::from([file.ino]),
    )
    .expect("apply ready foreign overwrite");

    let object_ids = pg
        .lookup_regular_file_slices(file.ino, 0, remote_attr.size)
        .expect("lookup merged graph")
        .into_iter()
        .filter_map(|span| span.payload.map(|payload| payload.object_id))
        .collect::<Vec<_>>();
    assert_eq!(
        object_ids,
        vec![remote_payload.object_id],
        "ready remote overwrite should replace, not splice into, a larger same-epoch protected graph"
    );
    assert_eq!(
        pg.get_attr(file.ino)
            .expect("load applied serving attr")
            .size,
        remote_attr.size,
        "ready remote overwrite should replace the larger protected serving size"
    );
}

#[test]
fn ready_foreign_overwrite_attr_after_separate_publish_replaces_larger_same_epoch_attr() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(
            ROOT_INO,
            b"protected-ready-overwrite-separate.txt",
            0,
            0,
            0o644,
        )
        .expect("create file");
    set_file_state(&pg, file.ino, 275, 3);
    let local_payload = PayloadRef::new_partial(77_093, 275);
    pg.stage_payload_slice(file.ino, 0, &local_payload)
        .expect("stage local payload");
    mark_overlay_objects_uploaded(&pg, file.ino, 3, &[local_payload.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 3)
            .expect("publish local payload"),
        "local payload publish should succeed"
    );

    let mut remote_attr = pg.get_attr(file.ino).expect("load local attr");
    remote_attr.size = 270;
    remote_attr.committed_size = 270;
    remote_attr.mtime = remote_attr.mtime.saturating_add(1);
    remote_attr.ctime = remote_attr.ctime.saturating_add(1);
    let remote_payload = PayloadRef::new_partial(77_094, 270);
    let remote_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: vec![(
            ChunkId(0),
            vec![SliceRecord {
                slice_id: SliceId(0),
                order: SliceOrder(0),
                range: SliceRange::new(0, 270).expect("remote overwrite range"),
                payload: Some(remote_payload),
                payload_state: PayloadRefState::Published,
            }],
        )],
    };
    let protected = HashSet::from([file.ino]);

    apply_foreign_batch(
        &pg,
        std::slice::from_ref(&remote_publish),
        &OverlayConflictSets::default(),
        &protected,
    )
    .expect("apply foreign publish batch");
    apply_foreign_batch(
        &pg,
        &[MetaEvent::SetAttr { attr: remote_attr }],
        &OverlayConflictSets::default(),
        &protected,
    )
    .expect("apply foreign attr batch");

    assert_eq!(
        pg.get_attr(file.ino).expect("load applied attr").size,
        270,
        "a ready foreign overwrite must shrink a protected attr when publish and attr are separate batches"
    );

    let mut stale_attr = pg.get_attr(file.ino).expect("load applied remote attr");
    stale_attr.size = 275;
    stale_attr.committed_size = 275;
    apply_foreign_batch(
        &pg,
        &[remote_publish, MetaEvent::SetAttr { attr: stale_attr }],
        &OverlayConflictSets::default(),
        &protected,
    )
    .expect("apply late partial ready attr batch");

    assert_eq!(
        pg.get_attr(file.ino).expect("load final attr").size,
        270,
        "a late partial ready attr must not restore a larger same-epoch size"
    );
}

#[test]
fn same_epoch_complete_publications_follow_pg_order_after_self_ack() {
    // Retained hotspot failures contain complete append and rewrite publications
    // in the same epoch. Check both PG orders, including self acknowledgment.
    for self_first in [true, false] {
        let (_dir, pg) = temp_pg_engine_for_unit();
        let file = create_published_small_file(&pg, ROOT_INO, b"same-epoch.txt", 77_095);
        let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
        pg.local_journal()
            .persist_flushed_event_seq(setup_end)
            .unwrap();

        set_file_state(&pg, file.ino, 402, 3);
        let local_payload = PayloadRef::new_partial(77_096, 402);
        pg.stage_payload_slice(file.ino, 0, &local_payload).unwrap();
        mark_overlay_objects_uploaded(&pg, file.ino, 3, &[local_payload.object_id]);
        assert!(
            pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 3)
                .unwrap()
        );
        let end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
        let local_events = pg.local.read_events_range(setup_end, end).unwrap();
        let projected = RemoteApplyCoordinator::project_local_batch(&local_events);
        let self_version = if self_first { 21 } else { 22 };
        pg.local_journal()
            .mark_local_event_ranges_published_with_prefix(
                &[LocalEventRange {
                    start: setup_end,
                    end,
                }],
                Some((
                    self_version,
                    vec![LocalEventRange {
                        start: setup_end,
                        end,
                    }],
                )),
            )
            .unwrap();
        let recent_flush = RecentFlush {
            batch_version: self_version,
            overlay: projected.overlay,
        };

        let mut updating = pg.get_attr(file.ino).unwrap();
        updating.size = 0;
        updating.committed_size = 0;
        updating.committed_content_epoch = 2;
        updating.upload_state = UploadState::Updating;
        updating.mtime += 1;
        updating.ctime = updating.mtime;
        let mut ready = updating.clone();
        ready.size = 205;
        ready.committed_size = 205;
        ready.committed_content_epoch = 3;
        ready.upload_state = UploadState::Ready;
        let remote_payload = PayloadRef::new_partial(77_097, 205);
        let remote_events = vec![
            MetaEvent::SetAttr { attr: updating },
            MetaEvent::PublishRegularFileBaseSlices {
                ino: file.ino,
                chunk_slices: vec![(
                    ChunkId(0),
                    vec![SliceRecord {
                        slice_id: SliceId(0),
                        order: SliceOrder(0),
                        range: SliceRange::new(0, 205).unwrap(),
                        payload: Some(remote_payload),
                        payload_state: PayloadRefState::Published,
                    }],
                )],
            },
            MetaEvent::SetAttr { attr: ready },
        ];
        let mut batches = vec![
            DecodedReplayBatch {
                batch_version: self_version,
                events: projected.events,
                is_self_batch: true,
            },
            DecodedReplayBatch {
                batch_version: if self_first { 22 } else { 21 },
                events: remote_events,
                is_self_batch: false,
            },
        ];
        batches.sort_by_key(|batch| batch.batch_version);
        pg.local_journal()
            .apply_replay_page_atomically(
                batches,
                Some(&recent_flush),
                RemoteReplayApplyContext {
                    last_seq: 20,
                    current_namespace_version: 20,
                    flushed_event_seq: setup_end,
                    next_event_seq: end,
                    initial_overlay: pg.local_journal().local_overlay_conflicts().unwrap(),
                },
            )
            .unwrap();
        pg.local_journal()
            .restore_pending_state_from_local_log()
            .unwrap();
        let attr = pg.get_attr(file.ino).unwrap();
        let (size, object_id) = if self_first {
            (205, 77_097)
        } else {
            (402, 77_096)
        };
        assert_eq!(
            (
                attr.size,
                attr.committed_size,
                attr.content_epoch,
                attr.committed_content_epoch,
                attr.upload_state
            ),
            (size, size, 3, 3, UploadState::Ready),
            "later PG batch must win; self_first={self_first}"
        );
        assert_eq!(
            lookup_object_ids(&pg, file.ino, size).unwrap(),
            vec![object_id],
            "later PG payload must win; self_first={self_first}"
        );
    }
}

#[test]
fn later_same_epoch_complete_foreign_publish_wins_with_older_timestamps() {
    // fix3-hot-21: the epoch-3 rewrite is PG v20 (207 bytes), then the
    // rebased append is v21 (406 bytes) with the original head's older mtime.
    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = pg
        .create_file(ROOT_INO, b"older-timestamp-append.txt", 0, 0, 0o644)
        .unwrap();
    set_file_state(&pg, file.ino, 207, 3);
    pg.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(77_100, 207))
        .unwrap();
    mark_overlay_objects_uploaded(&pg, file.ino, 3, &[77_100]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 3)
            .unwrap()
    );
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let setup = pg
        .local
        .read_events_range(pg.flushed_event_seq.load(Ordering::SeqCst), end)
        .unwrap();
    RemoteApplyCoordinator::new(&pg.local)
        .apply_visible_self_batch(&RemoteApplyCoordinator::project_local_batch(&setup).events)
        .unwrap();
    pg.local_journal().persist_flushed_event_seq(end).unwrap();
    let mut updating = pg.get_attr(file.ino).unwrap();
    updating.size = 0;
    updating.committed_size = 0;
    updating.committed_content_epoch = 2;
    updating.upload_state = UploadState::Updating;
    updating.mtime -= 1;
    updating.ctime -= 1;
    let mut ready = updating.clone();
    ready.size = 406;
    ready.committed_size = 406;
    ready.committed_content_epoch = 3;
    ready.upload_state = UploadState::Ready;
    let slices = [(0, 203, 77_101), (203, 406, 77_102)]
        .into_iter()
        .enumerate()
        .map(|(index, (start, end, id))| SliceRecord {
            slice_id: SliceId(u64::try_from(index).unwrap()),
            order: SliceOrder(u64::try_from(index).unwrap()),
            range: SliceRange::new(start, end).unwrap(),
            payload: Some(PayloadRef::new_partial(id, end - start)),
            payload_state: PayloadRefState::Published,
        })
        .collect();
    pg.local_journal()
        .apply_replay_page_atomically(
            vec![DecodedReplayBatch {
                batch_version: 21,
                is_self_batch: false,
                events: vec![
                    MetaEvent::SetAttr { attr: updating },
                    MetaEvent::PublishRegularFileBaseSlices {
                        ino: file.ino,
                        chunk_slices: vec![(ChunkId(0), slices)],
                    },
                    MetaEvent::SetAttr { attr: ready },
                ],
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 20,
                current_namespace_version: 20,
                flushed_event_seq: end,
                next_event_seq: end,
                initial_overlay: pg.local_journal().local_overlay_conflicts().unwrap(),
            },
        )
        .unwrap();
    assert_eq!(
        pg.get_attr(file.ino).unwrap().size,
        406,
        "PG order must override writer timestamps"
    );
    assert_eq!(
        lookup_object_ids(&pg, file.ino, 406).unwrap(),
        vec![77_101, 77_102]
    );
}

#[test]
fn ready_foreign_partial_append_extends_same_epoch_committed_base() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(ROOT_INO, b"foreign-partial-append.txt", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&pg, file.ino, 227, 1);
    let original_payload = PayloadRef::new_partial(77_097, 227);
    pg.stage_payload_slice(file.ino, 0, &original_payload)
        .expect("stage original payload");
    mark_overlay_objects_uploaded(&pg, file.ino, 1, &[original_payload.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish original payload"),
        "original payload should be published"
    );

    let remote_append_payload = PayloadRef::new_partial(77_098, 223);
    let remote_append_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: vec![(
            ChunkId(0),
            vec![SliceRecord {
                slice_id: SliceId(0),
                order: SliceOrder(0),
                range: SliceRange::new(223, 446).expect("remote append range"),
                payload: Some(remote_append_payload),
                payload_state: PayloadRefState::Published,
            }],
        )],
    };
    let mut remote_attr = pg.get_attr(file.ino).expect("load committed attr");
    remote_attr.size = 446;
    remote_attr.committed_size = 446;
    remote_attr.content_epoch = 1;
    remote_attr.committed_content_epoch = 1;
    remote_attr.upload_state = UploadState::Ready;

    apply_foreign_batch(
        &pg,
        &[
            remote_append_publish,
            MetaEvent::SetAttr { attr: remote_attr },
        ],
        &OverlayConflictSets::default(),
        &HashSet::new(),
    )
    .expect("apply ready foreign append");

    assert_eq!(
        pg.get_attr(file.ino).expect("load final attr").size,
        446,
        "a ready partial append must extend the same-epoch committed base"
    );
}

#[test]
fn late_older_foreign_publish_does_not_restore_local_truncated_size() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(ROOT_INO, b"late-older-publish.txt", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&pg, file.ino, 275, 2);
    let original_payload = PayloadRef::new_partial(77_099, 275);
    pg.stage_payload_slice(file.ino, 0, &original_payload)
        .expect("stage original payload");
    mark_overlay_objects_uploaded(&pg, file.ino, 2, &[original_payload.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 2)
            .expect("publish original payload"),
        "original payload should be published"
    );
    let stale_attr = pg.get_attr(file.ino).expect("load original attr");

    set_file_state(&pg, file.ino, 270, 3);
    let replacement_payload = PayloadRef::new_partial(77_100, 270);
    pg.stage_payload_slice(file.ino, 0, &replacement_payload)
        .expect("stage replacement payload");
    mark_overlay_objects_uploaded(&pg, file.ino, 3, &[replacement_payload.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 3)
            .expect("publish replacement payload"),
        "replacement payload should be published"
    );
    assert_eq!(
        pg.get_attr(file.ino).expect("load truncated attr").size,
        270
    );

    let mut stale_updating_attr = stale_attr.clone();
    stale_updating_attr.size = 0;
    stale_updating_attr.content_epoch = 2;
    stale_updating_attr.committed_content_epoch = 1;
    stale_updating_attr.upload_state = UploadState::Updating;
    let protected_overlay = OverlayConflictSets {
        attr_inodes: HashSet::from([file.ino]),
        block_inodes: HashSet::from([file.ino]),
        ..OverlayConflictSets::default()
    };
    apply_foreign_batch(
        &pg,
        &[MetaEvent::SetAttr {
            attr: stale_updating_attr,
        }],
        &protected_overlay,
        &HashSet::from([file.ino]),
    )
    .expect("apply late older updating attr");
    let protected_attr = pg.get_attr(file.ino).expect("load protected attr");
    assert_eq!(protected_attr.size, 270);
    assert_eq!(protected_attr.committed_size, 270);
    assert_eq!(protected_attr.upload_state, UploadState::Ready);

    let stale_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: vec![(
            ChunkId(0),
            vec![SliceRecord {
                slice_id: SliceId(0),
                order: SliceOrder(0),
                range: SliceRange::new(0, 275).expect("stale payload range"),
                payload: Some(original_payload),
                payload_state: PayloadRefState::Published,
            }],
        )],
    };
    apply_foreign_batch(
        &pg,
        &[stale_publish, MetaEvent::SetAttr { attr: stale_attr }],
        &OverlayConflictSets::default(),
        &HashSet::new(),
    )
    .expect("apply late older foreign publish");

    assert_eq!(
        pg.get_attr(file.ino).expect("load final attr").size,
        270,
        "an older foreign publish must not restore the truncated local size"
    );
    assert_eq!(
        lookup_object_ids(&pg, file.ino, 270).expect("load final payload"),
        vec![replacement_payload.object_id],
        "an older foreign publish must not replace the truncated local payload"
    );
}

#[test]
fn late_older_foreign_updating_attr_does_not_hide_newer_local_ready_state() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(ROOT_INO, b"late-older-updating.txt", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&pg, file.ino, 275, 1);
    let original_payload = PayloadRef::new_partial(77_101, 275);
    pg.stage_payload_slice(file.ino, 0, &original_payload)
        .expect("stage original payload");
    mark_overlay_objects_uploaded(&pg, file.ino, 1, &[original_payload.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish original payload")
    );
    let stale_attr = pg.get_attr(file.ino).expect("load original attr");
    pg.local
        .apply_replica_events_to_base(&[MetaEvent::SetAttr {
            attr: stale_attr.clone(),
        }])
        .expect("acknowledge original base attr");

    set_file_state(&pg, file.ino, 270, 3);
    let replacement_payload = PayloadRef::new_partial(77_102, 270);
    pg.stage_payload_slice(file.ino, 0, &replacement_payload)
        .expect("stage replacement payload");
    mark_overlay_objects_uploaded(&pg, file.ino, 3, &[replacement_payload.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 3)
            .expect("publish replacement payload")
    );

    let mut stale_updating_attr = stale_attr;
    stale_updating_attr.size = 0;
    stale_updating_attr.committed_size = 275;
    stale_updating_attr.content_epoch = 2;
    stale_updating_attr.committed_content_epoch = 1;
    stale_updating_attr.upload_state = UploadState::Updating;
    apply_foreign_batch(
        &pg,
        &[MetaEvent::SetAttr {
            attr: stale_updating_attr,
        }],
        &OverlayConflictSets::default(),
        &HashSet::new(),
    )
    .expect("apply stale updating attr");

    let attr = pg.get_attr(file.ino).expect("load final attr");
    assert_eq!(attr.size, 270);
    assert_eq!(attr.committed_size, 270);
    assert_eq!(attr.upload_state, UploadState::Ready);
    assert_eq!(
        lookup_object_ids(&pg, file.ino, 270).expect("load replacement payload"),
        vec![replacement_payload.object_id]
    );
}

#[test]
fn late_self_updating_attr_does_not_restore_older_base_before_ready_replay() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(ROOT_INO, b"late-self-updating.txt", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&pg, file.ino, 275, 1);
    let original_payload = PayloadRef::new_partial(77_103, 275);
    pg.stage_payload_slice(file.ino, 0, &original_payload)
        .expect("stage original payload");
    mark_overlay_objects_uploaded(&pg, file.ino, 1, &[original_payload.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish original payload")
    );
    let stale_attr = pg.get_attr(file.ino).expect("load original attr");
    pg.local
        .apply_replica_events_to_base(&[MetaEvent::SetAttr {
            attr: stale_attr.clone(),
        }])
        .expect("acknowledge original base attr");

    set_file_state(&pg, file.ino, 270, 3);
    let replacement_payload = PayloadRef::new_partial(77_104, 270);
    pg.stage_payload_slice(file.ino, 0, &replacement_payload)
        .expect("stage replacement payload");
    mark_overlay_objects_uploaded(&pg, file.ino, 3, &[replacement_payload.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 3)
            .expect("publish replacement payload")
    );

    let mut stale_updating_attr = stale_attr;
    stale_updating_attr.size = 275;
    stale_updating_attr.committed_size = 275;
    stale_updating_attr.content_epoch = 3;
    stale_updating_attr.committed_content_epoch = 1;
    stale_updating_attr.upload_state = UploadState::Updating;
    apply_visible_self_batch(
        &pg,
        &[MetaEvent::SetAttr {
            attr: stale_updating_attr,
        }],
    )
    .expect("apply stale self attr");
    assert_eq!(
        pg.local
            .get_base_attr(file.ino)
            .expect("load base attr")
            .expect("base attr exists")
            .upload_state,
        UploadState::Ready,
        "a stale self Updating attr must not replace the published base marker"
    );

    let ready_attr = pg.get_attr(file.ino).expect("load current attr");
    apply_visible_self_batch(&pg, &[MetaEvent::SetAttr { attr: ready_attr }])
        .expect("replay current ready attr");

    let attr = pg.get_attr(file.ino).expect("load final attr");
    assert_eq!(attr.size, 270);
    assert_eq!(attr.committed_size, 270);
    assert_eq!(attr.upload_state, UploadState::Ready);
    assert_eq!(
        lookup_object_ids(&pg, file.ino, 270).expect("load replacement payload"),
        vec![replacement_payload.object_id]
    );
}

#[test]
fn stale_self_updating_attr_does_not_filter_ready_publish_in_same_batch() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(ROOT_INO, b"self-updating-then-ready.txt", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&pg, file.ino, 275, 1);
    let original_payload = PayloadRef::new_partial(77_203, 275);
    pg.stage_payload_slice(file.ino, 0, &original_payload)
        .expect("stage original payload");
    mark_overlay_objects_uploaded(&pg, file.ino, 1, &[original_payload.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish original payload")
    );
    let original_attr = pg.get_attr(file.ino).expect("load original attr");

    set_file_state(&pg, file.ino, 270, 3);
    let replacement_payload = PayloadRef::new_partial(77_204, 270);
    pg.stage_payload_slice(file.ino, 0, &replacement_payload)
        .expect("stage replacement payload");
    mark_overlay_objects_uploaded(&pg, file.ino, 3, &[replacement_payload.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 3)
            .expect("publish replacement payload locally")
    );
    let ready_attr = pg.get_attr(file.ino).expect("load ready replacement attr");

    pg.local
        .apply_replica_events_to_base(&[MetaEvent::SetAttr {
            attr: original_attr.clone(),
        }])
        .expect("restore stale base attr before self replay");

    let mut stale_updating_attr = original_attr;
    stale_updating_attr.content_epoch = ready_attr.content_epoch;
    stale_updating_attr.upload_state = UploadState::Updating;
    let replacement_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: vec![(
            ChunkId(0),
            vec![
                SliceRecord {
                    slice_id: SliceId(0),
                    order: SliceOrder(0),
                    range: SliceRange::new(0, 270).expect("replacement payload range"),
                    payload: Some(replacement_payload),
                    payload_state: PayloadRefState::Published,
                },
                SliceRecord {
                    slice_id: SliceId(1),
                    order: SliceOrder(1),
                    range: SliceRange::new(270, 275).expect("truncated tail range"),
                    payload: None,
                    payload_state: PayloadRefState::Published,
                },
            ],
        )],
    };

    apply_visible_self_batch(
        &pg,
        &[
            MetaEvent::SetAttr {
                attr: stale_updating_attr,
            },
            replacement_publish,
            MetaEvent::SetAttr {
                attr: ready_attr.clone(),
            },
        ],
    )
    .expect("apply combined self publish batch");

    let base_attr = pg
        .local
        .get_base_attr(file.ino)
        .expect("load base attr")
        .expect("base attr exists");
    assert_eq!(base_attr.size, 270);
    assert_eq!(base_attr.committed_size, 270);
    assert_eq!(base_attr.content_epoch, 3);
    assert_eq!(base_attr.committed_content_epoch, 3);
    assert_eq!(base_attr.upload_state, UploadState::Ready);
}

#[test]
fn publish_without_ready_attr_preserves_protected_base_graph() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(ROOT_INO, b"protected-publish-only.txt", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&pg, file.ino, 235, 1);
    let local_head = PayloadRef::new_partial(77_080, 235);
    pg.stage_payload_slice(file.ino, 0, &local_head)
        .expect("stage local head");
    mark_overlay_objects_uploaded(&pg, file.ino, 1, &[local_head.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish local head"),
        "local head publish should succeed"
    );

    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay conflicts");
    let remote_head = PayloadRef::new_partial(77_081, 231);
    let remote_tail = PayloadRef::new_partial(77_082, 231);
    let remote_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: vec![(
            ChunkId(0),
            vec![
                SliceRecord {
                    slice_id: SliceId(0),
                    order: SliceOrder(0),
                    range: SliceRange::new(0, 231).expect("head range"),
                    payload: Some(remote_head),
                    payload_state: PayloadRefState::Published,
                },
                SliceRecord {
                    slice_id: SliceId(1),
                    order: SliceOrder(1),
                    range: SliceRange::new(231, 462).expect("tail range"),
                    payload: Some(remote_tail),
                    payload_state: PayloadRefState::Published,
                },
            ],
        )],
    };

    apply_foreign_batch(&pg, &[remote_publish], &overlay, &HashSet::from([file.ino]))
        .expect("apply publish-only foreign batch");

    let object_ids = pg
        .lookup_regular_file_slices(file.ino, 0, 462)
        .expect("lookup merged graph")
        .into_iter()
        .filter_map(|span| span.payload.map(|payload| payload.object_id))
        .collect::<Vec<_>>();
    assert_eq!(
        object_ids,
        vec![local_head.object_id, remote_tail.object_id],
        "publish-only foreign batches are not authoritative enough to replace protected base ranges"
    );
}

#[test]
fn unpublished_name_protection_uses_canonical_parents() {
    for merge_in_page in [false, true] {
        let (_dir, pg) = temp_pg_engine_for_unit();
        let (canonical, alias) = (ROOT_INO + 9_500, ROOT_INO + 9_600);
        replay_foreign_page(&pg, 1, create_dir_events(canonical, ROOT_INO, b"merged"));
        if !merge_in_page {
            replay_foreign_page(&pg, 2, create_dir_events(alias, ROOT_INO, b"merged"));
        }
        let draft = pg.create_file(canonical, b"private", 0, 0, 0o644).unwrap();
        let end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
        pg.local_journal().persist_flushed_event_seq(end).unwrap();
        let mut batches = Vec::new();
        if merge_in_page {
            batches.push(DecodedReplayBatch {
                batch_version: 2,
                is_self_batch: false,
                events: create_dir_events(alias, ROOT_INO, b"merged"),
            });
        }
        batches.push(DecodedReplayBatch {
            batch_version: 3,
            is_self_batch: false,
            events: create_dir_events(ROOT_INO + 9_601, alias, b"private"),
        });
        pg.local_journal()
            .apply_replay_page_atomically(
                batches,
                None,
                RemoteReplayApplyContext {
                    last_seq: if merge_in_page { 1 } else { 2 },
                    current_namespace_version: 1,
                    flushed_event_seq: end,
                    next_event_seq: end,
                    initial_overlay: pg.local_journal().local_overlay_conflicts().unwrap(),
                },
            )
            .unwrap();
        assert_eq!(
            pg.lookup(canonical, b"private")
                .expect("canonical private binding")
                .ino,
            draft.ino,
            "alias rewrite must preserve local ownership, merge_in_page={merge_in_page}"
        );
    }
}

#[test]
fn acknowledged_unpublished_namespace_stays_local_until_publication() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let draft = pg
        .create_file(ROOT_INO, b"local-only", 0, 0, 0o644)
        .unwrap();
    let start = pg.flushed_event_seq.load(Ordering::SeqCst);
    pg.create_dir(ROOT_INO, b"visible-anchor", 0, 0, 0o755)
        .unwrap();
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let events = pg.local.read_events_range(start, end).unwrap();
    let projected = RemoteApplyCoordinator::project_local_batch(&events);
    pg.local_journal()
        .apply_replay_page_atomically(
            vec![DecodedReplayBatch {
                batch_version: 1,
                events: projected.events,
                is_self_batch: true,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: start,
                next_event_seq: end,
                initial_overlay: pg.local_journal().local_overlay_conflicts().unwrap(),
            },
        )
        .unwrap();
    assert_eq!(pg.flushed_event_seq.load(Ordering::SeqCst), end);

    let recent = RecentFlush {
        batch_version: 1,
        overlay: OverlayConflictSets {
            dentry_keys: HashSet::from([encode_dentry_key(ROOT_INO, b"local-only")]),
            ..OverlayConflictSets::default()
        },
    };
    RemoteApplyCoordinator::new(&pg.local)
        .reconcile_recent_flush(
            Some(&recent),
            1,
            &pg.local_journal().local_overlay_conflicts().unwrap(),
        )
        .unwrap();
    assert_eq!(
        pg.lookup(ROOT_INO, b"local-only")
            .expect("post-pull keeps private name")
            .ino,
        draft.ino
    );

    pg.local_journal()
        .apply_replay_page_atomically(
            vec![DecodedReplayBatch {
                batch_version: 2,
                is_self_batch: false,
                events: vec![
                    MetaEvent::SetAttr {
                        attr: InodeAttr::new_dir(88_401, ROOT_INO, 0, 0, 0o755),
                    },
                    MetaEvent::AddEntry {
                        parent: ROOT_INO,
                        name: b"local-only".to_vec(),
                        entry: DirEntryValue {
                            ino: 88_401,
                            kind: FileType::Directory,
                        },
                    },
                ],
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 1,
                current_namespace_version: 1,
                flushed_event_seq: end,
                next_event_seq: end,
                initial_overlay: pg.local_journal().local_overlay_conflicts().unwrap(),
            },
        )
        .unwrap();
    assert_eq!(
        pg.lookup(ROOT_INO, b"local-only")
            .expect("next page keeps private name")
            .ino,
        draft.ino
    );

    set_file_state(&pg, draft.ino, 64, 1);
    pg.stage_payload_slice(draft.ino, 0, &PayloadRef::new_partial(77_403, 64))
        .unwrap();
    mark_overlay_objects_uploaded(&pg, draft.ino, 1, &[77_403]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(draft.ino, 1)
            .unwrap()
    );
    let publish_end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let events = pg.local.read_events_range(end, publish_end).unwrap();
    let projected = RemoteApplyCoordinator::project_local_batch(&events);
    let range = LocalEventRange {
        start: end,
        end: publish_end,
    };
    pg.local_journal()
        .mark_local_event_ranges_published_with_prefix(&[range], Some((3, vec![range])))
        .unwrap();
    pg.local_journal()
        .apply_replay_page_atomically(
            vec![
                DecodedReplayBatch {
                    batch_version: 3,
                    events: projected.events,
                    is_self_batch: true,
                },
                DecodedReplayBatch {
                    batch_version: 4,
                    events: vec![
                        MetaEvent::RemoveEntry {
                            parent: ROOT_INO,
                            name: b"local-only".to_vec(),
                        },
                        MetaEvent::RemoveAttr { ino: draft.ino },
                    ],
                    is_self_batch: false,
                },
            ],
            None,
            RemoteReplayApplyContext {
                last_seq: 2,
                current_namespace_version: 2,
                flushed_event_seq: end,
                next_event_seq: publish_end,
                initial_overlay: pg.local_journal().local_overlay_conflicts().unwrap(),
            },
        )
        .unwrap();
    assert!(
        matches!(
            pg.lookup(ROOT_INO, b"local-only"),
            Err(MetaError::EntryNotFound { .. })
        ),
        "published names must follow a later foreign unlink, even in the same page"
    );
}

#[test]
fn self_ack_preserves_recreated_draft_hidden_inside_published_batch() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack setup");
    create_published_small_file(&pg, ROOT_INO, b"NEWPCB.PPT", 77_402);
    pg.rename_atomic(
        ROOT_INO,
        b"NEWPCB.PPT",
        ROOT_INO,
        b"PPTC402.TMP",
        true,
        false,
    )
    .expect("rename old version");
    let draft = pg
        .create_file(ROOT_INO, b"NEWPCB.PPT", 0, 0, 0o644)
        .expect("recreate source");
    pg.create_dir(ROOT_INO, b"other-client-visible-op", 0, 0, 0o755)
        .expect("visible trailing operation");
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let events = pg.local.read_events_range(start, end).expect("batch");
    let projected = RemoteApplyCoordinator::project_local_batch(&events);
    assert!(
        !projected.events.iter().any(|event| matches!(event,
            MetaEvent::AddEntry { entry, .. } if entry.ino == draft.ino
        )),
        "new draft must stay private"
    );
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(&events, &projected.events, None)
            .expect("match actual publication prefix"),
        Some(events.len()),
        "the trailing visible operation makes self ack consume the hidden draft"
    );
    let range = LocalEventRange { start, end };
    pg.local_journal()
        .mark_local_event_ranges_published_with_prefix(&[range], Some((1, vec![range])))
        .expect("publish projected batch");
    pg.local_journal()
        .apply_replay_page_atomically(
            vec![DecodedReplayBatch {
                batch_version: 1,
                events: projected.events,
                is_self_batch: true,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: start,
                next_event_seq: end,
                initial_overlay: pg
                    .local_journal()
                    .local_overlay_conflicts()
                    .expect("overlay"),
            },
        )
        .expect("self replay");
    assert_eq!(
        pg.lookup(ROOT_INO, b"NEWPCB.PPT")
            .expect("hidden draft after self ack")
            .ino,
        draft.ino
    );
}

#[test]
fn hidden_uploading_rename_survives_recent_flush_reconciliation() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack setup");
    let file = pg
        .create_file(ROOT_INO, b"NEWTIPS.PPT", 0, 0, 0o644)
        .expect("create");
    set_file_state(&pg, file.ino, 4096, 1);
    pg.rename_atomic(
        ROOT_INO,
        b"NEWTIPS.PPT",
        ROOT_INO,
        b"PPTC241.TMP",
        true,
        false,
    )
    .expect("rename uploading file");
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let events = pg
        .local
        .read_events_range(start, end)
        .expect("local events");
    let projected = RemoteApplyCoordinator::project_local_batch(&events);
    assert!(
        !projected.events.iter().any(|event| matches!(event,
            MetaEvent::SetAttr { attr } if attr.ino == file.ino
        )),
        "uploading inode must remain absent from the remote base"
    );
    pg.local_journal()
        .mark_local_event_ranges_published(&[LocalEventRange { start, end }])
        .expect("mark published");
    let recent = RecentFlush {
        batch_version: 1,
        overlay: projected.overlay,
    };
    apply_self_replay(
        &pg,
        projected.events,
        start,
        end,
        pg.local_journal()
            .local_overlay_conflicts()
            .expect("overlay"),
    );
    assert_eq!(
        pg.lookup(ROOT_INO, b"PPTC241.TMP")
            .expect("name after replay")
            .ino,
        file.ino
    );
    pg.local_journal()
        .persist_local_version(1)
        .expect("replay position");
    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay before publication");
    let mut ready = pg.get_attr(file.ino).expect("uploading attrs");
    ready.committed_size = ready.size;
    ready.committed_content_epoch = ready.content_epoch;
    ready.upload_state = UploadState::Ready;
    // Publication may commit after the post-pull pass samples journal protection.
    pg.set_attr(&ready).expect("finish local publication");
    RemoteApplyCoordinator::new(&pg.local)
        .reconcile_recent_flush(Some(&recent), 1, &overlay)
        .expect("recent flush reconcile");
    assert_eq!(
        pg.lookup(ROOT_INO, b"PPTC241.TMP")
            .expect("name after recent flush")
            .ino,
        file.ino
    );
    pg.unlink(ROOT_INO, b"PPTC241.TMP")
        .expect("unlink successful rename destination");
}

#[test]
fn repair_snapshot_and_pending_replay_keeps_uploading_renamed_entry_lifecycle_and_visibility() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let (_remote_dir, remote) = temp_pg_engine_for_unit();

    let setup_start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup start");
    let receipt = pg
        .create_dir(ROOT_INO, b"receipt", 0, 0, 0o755)
        .expect("create receipt dir");
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    let setup_events = pg
        .local
        .read_events_range(setup_start, setup_end)
        .expect("setup events");
    let projected_setup = RemoteApplyCoordinator::project_local_batch(&setup_events);
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("ack setup flush");
    apply_visible_self_batch(&pg, &projected_setup.events).expect("self replay setup");
    remote
        .local
        .apply_replica_events_to_base(&projected_setup.events)
        .expect("remote base setup");
    remote
        .local
        .apply_replica_serving_state(&projected_setup.events)
        .expect("remote serving setup");
    let pre_crash_remote_snapshot = remote
        .local
        .export_remote_snapshot()
        .expect("export pre-crash remote snapshot");

    // Pre-crash writes while S3 is paused: Uploading file renamed into receipt/data.
    let file = pg
        .create_file(ROOT_INO, b"offline.bin", 0, 0, 0o644)
        .expect("create offline file");
    set_file_state(&pg, file.ino, 32, 1);
    pg.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(77_404, 32))
        .expect("stage slice");
    pg.rename_atomic(ROOT_INO, b"offline.bin", receipt.ino, b"data", false, false)
        .expect("retain rename into receipt/data");

    assert_eq!(
        pg.lookup(receipt.ino, b"data")
            .expect("pre-crash lookup")
            .ino,
        file.ino
    );
    assert_eq!(
        pg.local
            .get_inode_lifecycle(file.ino)
            .expect("pre-crash lifecycle")
            .expect("pre-crash lifecycle row")
            .state,
        InodeLifecycleState::LocalOnly
    );

    // Repair reopen imports PG snapshot (clearing INODE_LIFECYCLE_TABLE) and replays pending local log.
    pg.local
        .import_remote_snapshot_preserving_local_event_log(&pre_crash_remote_snapshot)
        .expect("import pre-crash remote snapshot preserving local event log");
    pg.local_journal()
        .restore_pending_state_from_local_log()
        .expect("restore pending state from local log");

    let replayed_lifecycle = pg
        .local
        .get_inode_lifecycle(file.ino)
        .expect("load lifecycle after pending replay")
        .expect("replayed uploading file must restore its INODE_LIFECYCLE_TABLE row");
    assert_eq!(replayed_lifecycle.state, InodeLifecycleState::LocalOnly);
    assert_eq!(
        replayed_lifecycle.retention,
        PayloadRetentionClass::PinnedUnpublished
    );

    // Subsequent flush hides the Uploading SetAttr while committing RenameEntry to base,
    // making receipt/data a non-overlay base dentry with base_attr == None.
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let pending_events = pg
        .local
        .read_events_range(setup_end, end)
        .expect("pending events");
    let projected = RemoteApplyCoordinator::project_local_batch(&pending_events);
    assert!(
        !projected
            .events
            .iter()
            .any(|event| matches!(event, MetaEvent::SetAttr { attr } if attr.ino == file.ino)),
        "uploading inode must stay hidden from remote base"
    );
    pg.local_journal()
        .mark_local_event_ranges_published(&[LocalEventRange {
            start: setup_end,
            end,
        }])
        .expect("mark pending range published");
    apply_self_replay(
        &pg,
        projected.events,
        setup_end,
        end,
        pg.local_journal()
            .local_overlay_conflicts()
            .expect("overlay"),
    );

    assert_eq!(
        pg.lookup(receipt.ino, b"data")
            .expect("receipt/data must stay visible when base dentry matches serving")
            .ino,
        file.ino
    );
    assert!(
        pg.readdir(receipt.ino)
            .expect("readdir receipt")
            .iter()
            .any(|entry| entry.name == b"data" && entry.ino == file.ino),
        "readdir(receipt) must expose retained data entry"
    );
    pg.rename_atomic(
        receipt.ino,
        b"data",
        ROOT_INO,
        b"restored.bin",
        false,
        false,
    )
    .expect("restore rename from receipt/data must succeed");
    assert_eq!(
        pg.lookup(ROOT_INO, b"restored.bin")
            .expect("lookup restored file")
            .ino,
        file.ino
    );
}

#[test]
fn pending_replay_preserves_deleted_before_publish_lifecycle_and_deferred_cleanup() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let (_remote_dir, remote) = temp_pg_engine_for_unit();

    let setup_start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup start");
    pg.create_dir(ROOT_INO, b"setup", 0, 0, 0o755)
        .expect("create setup dir");
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    let setup_events = pg
        .local
        .read_events_range(setup_start, setup_end)
        .expect("setup events");
    let projected_setup = RemoteApplyCoordinator::project_local_batch(&setup_events);
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("ack setup flush");
    apply_visible_self_batch(&pg, &projected_setup.events).expect("self replay setup");
    remote
        .local
        .apply_replica_events_to_base(&projected_setup.events)
        .expect("remote base setup");
    remote
        .local
        .apply_replica_serving_state(&projected_setup.events)
        .expect("remote serving setup");
    let pre_crash_remote_snapshot = remote
        .local
        .export_remote_snapshot()
        .expect("export pre-crash remote snapshot");

    let file = pg
        .create_file(ROOT_INO, b"unpublished-delete.bin", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&pg, file.ino, 64, 1);
    pg.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(77_405, 64))
        .expect("stage payload");
    mark_overlay_objects_uploaded(&pg, file.ino, 1, &[77_405]);
    pg.unlink(ROOT_INO, b"unpublished-delete.bin")
        .expect("unlink before publish");

    let before_replay = pg
        .local
        .get_inode_lifecycle(file.ino)
        .expect("load lifecycle before replay")
        .expect("deleted-before-publish row");
    assert_eq!(
        before_replay.state,
        InodeLifecycleState::DeletedBeforePublish
    );
    assert_eq!(before_replay.deferred_cleanup_object_ids, vec![77_405]);

    pg.local
        .import_remote_snapshot_preserving_local_event_log(&pre_crash_remote_snapshot)
        .expect("import pre-crash remote snapshot preserving local event log");
    pg.local_journal()
        .restore_pending_state_from_local_log()
        .expect("restore pending state from local log");

    let after_replay = pg
        .local
        .get_inode_lifecycle(file.ino)
        .expect("load lifecycle after replay")
        .expect(
            "deleted-before-publish row must survive repair snapshot import and pending replay",
        );
    assert_eq!(
        after_replay.state,
        InodeLifecycleState::DeletedBeforePublish
    );
    assert_eq!(after_replay.deferred_cleanup_object_ids, vec![77_405]);
}

#[test]
fn pending_replay_preserves_deleted_before_publish_for_published_file_edited_before_unlink() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let (_remote_dir, remote) = temp_pg_engine_for_unit();

    let setup_start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup start");
    let file = create_published_small_file(&pg, ROOT_INO, b"published-then-dirtied.bin", 77_406);
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    let setup_events = pg
        .local
        .read_events_range(setup_start, setup_end)
        .expect("setup events");
    let projected_setup = RemoteApplyCoordinator::project_local_batch(&setup_events);
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("ack setup flush");
    apply_visible_self_batch(&pg, &projected_setup.events).expect("self replay setup");
    remote
        .local
        .apply_replica_events_to_base(&projected_setup.events)
        .expect("remote base setup");
    remote
        .local
        .apply_replica_serving_state(&projected_setup.events)
        .expect("remote serving setup");
    let pre_crash_remote_snapshot = remote
        .local
        .export_remote_snapshot()
        .expect("export pre-crash remote snapshot");

    set_file_state(&pg, file.ino, 128, 2);
    pg.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(77_407, 128))
        .expect("stage local dirty slice");
    mark_overlay_objects_uploaded(&pg, file.ino, 2, &[77_407]);
    pg.unlink(ROOT_INO, b"published-then-dirtied.bin")
        .expect("unlink dirtied published file before publish");

    let before_replay = pg
        .local
        .get_inode_lifecycle(file.ino)
        .expect("load lifecycle before replay")
        .expect("deleted-before-publish row");
    assert_eq!(
        before_replay.state,
        InodeLifecycleState::DeletedBeforePublish
    );
    assert!(before_replay.has_published_base);
    assert_eq!(before_replay.deferred_cleanup_object_ids, vec![77_407]);

    pg.local
        .import_remote_snapshot_preserving_local_event_log(&pre_crash_remote_snapshot)
        .expect("import pre-crash remote snapshot preserving local event log");
    pg.local_journal()
        .restore_pending_state_from_local_log()
        .expect("restore pending state from local log");

    let after_replay = pg
        .local
        .get_inode_lifecycle(file.ino)
        .expect("load lifecycle after replay")
        .expect("deleted-before-publish row must survive repair import and pending replay");
    assert_eq!(
        after_replay.state,
        InodeLifecycleState::DeletedBeforePublish
    );
    assert!(after_replay.has_published_base);
    assert_eq!(after_replay.deferred_cleanup_object_ids, vec![77_407]);
}

#[test]
fn catch_up_checkpoint_preserve_local_state_keeps_deleted_before_publish_and_hides_inode() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let (_remote_dir, remote) = temp_pg_engine_for_unit();

    let setup_start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup start");
    let file = create_published_small_file(&pg, ROOT_INO, b"catchup-deleted.bin", 77_408);
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    let setup_events = pg
        .local
        .read_events_range(setup_start, setup_end)
        .expect("setup events");
    let projected_setup = RemoteApplyCoordinator::project_local_batch(&setup_events);
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("ack setup flush");
    apply_visible_self_batch(&pg, &projected_setup.events).expect("self replay setup");
    remote
        .local
        .apply_replica_events_to_base(&projected_setup.events)
        .expect("remote base setup");
    remote
        .local
        .apply_replica_serving_state(&projected_setup.events)
        .expect("remote serving setup");
    let checkpoint = remote
        .local
        .begin_serving_checkpoint_snapshot()
        .expect("begin checkpoint snapshot")
        .export_serving_checkpoint()
        .expect("export remote serving checkpoint");

    set_file_state(&pg, file.ino, 128, 2);
    pg.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(77_409, 128))
        .expect("stage local dirty slice");
    mark_overlay_objects_uploaded(&pg, file.ino, 2, &[77_409]);
    pg.unlink(ROOT_INO, b"catchup-deleted.bin")
        .expect("unlink before publish");

    pg.import_serving_checkpoint_locked(
        StartupSnapshotImportMode::PreserveLocalState,
        &checkpoint,
        1,
    )
    .expect("catch-up checkpoint import preserving local state");

    let after_catchup = pg
        .local
        .get_inode_lifecycle(file.ino)
        .expect("load lifecycle after catch-up")
        .expect("deleted-before-publish row must survive catch-up checkpoint import");
    assert_eq!(
        after_catchup.state,
        InodeLifecycleState::DeletedBeforePublish
    );
    assert!(after_catchup.has_published_base);
    assert_eq!(after_catchup.deferred_cleanup_object_ids, vec![77_409]);
    assert!(matches!(
        pg.get_attr(file.ino),
        Err(MetaError::InodeNotFound(ino)) if ino == file.ino
    ));
    assert!(matches!(
        pg.lookup(ROOT_INO, b"catchup-deleted.bin"),
        Err(MetaError::EntryNotFound { .. })
    ));
}

#[test]
fn replay_reconcile_resets_stale_regular_file_serving_attr() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = pg
        .create_file(ROOT_INO, b"recent-flush-stale-serving.txt", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&pg, file.ino, 227, 3);
    let local_payload = PayloadRef::new_partial(91_011, 227);
    pg.stage_payload_slice(file.ino, 0, &local_payload)
        .expect("stage local payload");
    mark_overlay_objects_uploaded(&pg, file.ino, 3, &[local_payload.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 3)
            .expect("publish local payload"),
        "local publish should succeed"
    );
    let events_start = pg.flushed_event_seq.load(Ordering::SeqCst);
    let events_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("events end");
    let local_events = pg
        .local
        .read_events_range(events_start, events_end)
        .expect("read local events");
    pg.local_journal()
        .persist_flushed_event_seq(events_end)
        .expect("mark local publish flushed");

    let mut remote_attr = pg.get_attr(file.ino).expect("load published attr");
    remote_attr.size = 446;
    remote_attr.committed_size = 446;
    remote_attr.content_epoch = 4;
    remote_attr.committed_content_epoch = 4;
    remote_attr.upload_state = UploadState::Ready;
    assert_eq!(
        pg.get_attr(file.ino).expect("load stale serving attr").size,
        227
    );

    let recent_flush = RecentFlush {
        batch_version: 7,
        overlay: RemoteApplyCoordinator::overlay_conflicts_for_events(
            &RemoteApplyCoordinator::project_remote_events(&local_events),
        ),
    };
    pg.local_journal()
        .apply_replay_page_atomically(
            vec![DecodedReplayBatch {
                batch_version: 7,
                is_self_batch: false,
                events: vec![MetaEvent::SetAttr {
                    attr: remote_attr.clone(),
                }],
            }],
            Some(&recent_flush),
            RemoteReplayApplyContext {
                last_seq: 6,
                current_namespace_version: 6,
                flushed_event_seq: events_end,
                next_event_seq: events_end,
                initial_overlay: pg
                    .local_journal()
                    .local_overlay_conflicts()
                    .expect("overlay"),
            },
        )
        .expect("replay authoritative base attr");

    assert_eq!(
        pg.get_attr(file.ino).expect("load reconciled attr").size,
        remote_attr.size,
        "transactional replay must reset stale regular-file serving attrs from base"
    );
}

#[test]
fn unit_remote_projection_preserves_nested_base_graph_publish() {
    let (_writer_dir, writer) = temp_pg_engine_for_unit();
    let (_remote_dir, remote) = temp_pg_engine_for_unit();

    let start = writer.local.get_counter(NEXT_EVENT_SEQ).expect("start seq");
    let dir = writer
        .create_dir(ROOT_INO, b"nested", 0, 0, 0o755)
        .expect("create dir");
    let file = writer
        .create_file(dir.ino, b"leaf.bin", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&writer, file.ino, 4096, 1);
    let block = PayloadRef::new_partial(701, 4096);
    writer
        .stage_payload_slice(file.ino, 0, &block)
        .expect("set payload slice");
    mark_overlay_objects_uploaded(&writer, file.ino, 1, &[block.object_id]);
    assert!(
        writer
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish base graph"),
        "publish must succeed"
    );
    let end = writer.local.get_counter(NEXT_EVENT_SEQ).expect("end seq");

    apply_projected_remote_range(&writer, &remote, start, end);

    let remote_dir = remote.lookup(ROOT_INO, b"nested").expect("lookup dir");
    let remote_file = remote
        .lookup(remote_dir.ino, b"leaf.bin")
        .expect("lookup file");
    assert_eq!(remote_file.ino, file.ino);
    let remote_attr = remote.get_attr(remote_file.ino).expect("get remote attr");
    assert_eq!(remote_attr.size, 4096);
    assert_eq!(remote_attr.committed_size, 4096);
    assert_eq!(remote_attr.committed_content_epoch, 1);
    assert_eq!(remote_attr.upload_state, UploadState::Ready);
    assert_eq!(
        lookup_object_ids(&remote, remote_file.ino, remote_attr.size).expect("remote object ids"),
        vec![block.object_id]
    );
}

#[test]
fn unit_remote_projection_base_graph_publish_replaces_base_graph_on_shrink() {
    let (_writer_dir, writer) = temp_pg_engine_for_unit();
    let (_remote_dir, remote) = temp_pg_engine_for_unit();
    let block_size = DEFAULT_BLOCK_SIZE as u64;

    let batch1_start = writer
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("batch1 start");
    let file = writer
        .create_file(ROOT_INO, b"shrink.bin", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&writer, file.ino, block_size + 4096, 1);
    let first = PayloadRef::new_full(1001, DEFAULT_BLOCK_SIZE);
    let second = PayloadRef::new_partial(block_size + 2, 4096);
    writer
        .stage_payload_slice(file.ino, 0, &first)
        .expect("set first block");
    writer
        .stage_payload_slice(file.ino, 1, &second)
        .expect("set second block");
    mark_overlay_objects_uploaded(&writer, file.ino, 1, &[first.object_id, second.object_id]);
    assert!(
        writer
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish initial base graph"),
        "initial base graph publish must succeed"
    );
    let batch1_end = writer
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("batch1 end");
    apply_projected_remote_range(&writer, &remote, batch1_start, batch1_end);

    assert_eq!(
        lookup_object_ids(&remote, file.ino, block_size + 4096).expect("remote initial object ids"),
        vec![first.object_id, second.object_id]
    );

    let batch2_start = batch1_end;
    set_file_state(&writer, file.ino, 4096, 2);
    writer
        .stage_payload_tombstone(file.ino, 1)
        .expect("remove second block for shrink");
    let replacement = PayloadRef::new_partial(block_size + 3, 4096);
    writer
        .stage_payload_slice(file.ino, 0, &replacement)
        .expect("set replacement payload slice");
    mark_overlay_objects_uploaded(&writer, file.ino, 2, &[replacement.object_id]);
    assert!(
        writer
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 2)
            .expect("publish shrink base graph"),
        "shrink base graph publish must succeed"
    );
    let batch2_end = writer
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("batch2 end");
    apply_projected_remote_range(&writer, &remote, batch2_start, batch2_end);

    let remote_attr = remote.get_attr(file.ino).expect("remote attr after shrink");
    assert_eq!(remote_attr.size, 4096);
    assert_eq!(remote_attr.committed_size, 4096);
    assert_eq!(remote_attr.committed_content_epoch, 2);
    assert_eq!(remote_attr.upload_state, UploadState::Ready);
    assert_eq!(
        lookup_object_ids(&remote, file.ino, remote_attr.size)
            .expect("remote object ids after shrink"),
        vec![replacement.object_id],
        "base graph publish must replace the full remote base graph and drop stale trailing blocks"
    );
}

#[test]
fn unit_remote_projection_updates_nested_file_after_temp_rename_then_publish() {
    let (_writer_dir, writer) = temp_pg_engine_for_unit();
    let (_remote_dir, remote) = temp_pg_engine_for_unit();
    let block_size = DEFAULT_BLOCK_SIZE as u64;

    let batch1_start = writer
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("batch1 start");
    let dir = writer
        .create_dir(ROOT_INO, b"drafts", 0, 0, 0o755)
        .expect("create dir");
    let file = writer
        .create_file(dir.ino, b"temp.bin", 0, 0, 0o644)
        .expect("create temp file");
    writer
        .rename(dir.ino, b"temp.bin", dir.ino, b"final.bin")
        .expect("rename temp to final");
    let batch1_end = writer
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("batch1 end");

    apply_projected_remote_range(&writer, &remote, batch1_start, batch1_end);

    let remote_dir = remote
        .lookup(ROOT_INO, b"drafts")
        .expect("lookup dir after rename");
    assert!(matches!(
        remote.lookup(remote_dir.ino, b"final.bin"),
        Err(MetaError::EntryNotFound { .. })
    ));

    let batch2_start = batch1_end;
    set_file_state(&writer, file.ino, block_size + 4096, 1);
    let block0 = PayloadRef::new_full(801, DEFAULT_BLOCK_SIZE);
    let block1 = PayloadRef::new_partial(802, 4096);
    writer
        .stage_payload_slice(file.ino, 0, &block0)
        .expect("set payload slice 0");
    writer
        .stage_payload_slice(file.ino, 1, &block1)
        .expect("set payload slice 1");
    mark_overlay_objects_uploaded(&writer, file.ino, 1, &[block0.object_id, block1.object_id]);
    assert!(
        writer
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish renamed base graph"),
        "publish after rename must succeed"
    );
    let batch2_end = writer
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("batch2 end");

    apply_projected_remote_range(&writer, &remote, batch2_start, batch2_end);

    let remote_file_after = remote
        .lookup(remote_dir.ino, b"final.bin")
        .expect("lookup final after publish");
    assert_eq!(remote_file_after.ino, file.ino);
    let remote_attr_after = remote
        .get_attr(remote_file_after.ino)
        .expect("attr after publish");
    assert_eq!(remote_attr_after.size, block_size + 4096);
    assert_eq!(remote_attr_after.committed_size, block_size + 4096);
    assert_eq!(remote_attr_after.upload_state, UploadState::Ready);
    assert_eq!(
        lookup_object_ids(&remote, remote_file_after.ino, remote_attr_after.size)
            .expect("remote object ids after publish"),
        vec![block0.object_id, block1.object_id]
    );
}

#[test]
fn unit_remote_projection_keeps_published_file_visible_when_unpublished_epoch_is_deleted() {
    let (_writer_dir, writer) = temp_pg_engine_for_unit();
    let (_remote_dir, remote) = temp_pg_engine_for_unit();

    let seed_start = writer
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("seed start");
    let dir = writer
        .create_dir(ROOT_INO, b"shared", 0, 0, 0o755)
        .expect("create dir");
    let file = writer
        .create_file(dir.ino, b"final.bin", 0, 0, 0o644)
        .expect("create final");
    set_file_state(&writer, file.ino, 4096, 1);
    let published = PayloadRef::new_partial(904, 4096);
    writer
        .stage_payload_slice(file.ino, 0, &published)
        .expect("set published payload slice");
    mark_overlay_objects_uploaded(&writer, file.ino, 1, &[published.object_id]);
    assert!(
        writer
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish seed base graph"),
        "seed publish must succeed"
    );
    let seed_end = writer.local.get_counter(NEXT_EVENT_SEQ).expect("seed end");

    apply_projected_remote_range(&writer, &remote, seed_start, seed_end);

    let remote_dir = remote.lookup(ROOT_INO, b"shared").expect("lookup dir");
    let remote_file = remote
        .lookup(remote_dir.ino, b"final.bin")
        .expect("lookup published file");
    assert_eq!(remote_file.ino, file.ino);

    let upload_start = seed_end;
    set_file_state(&writer, file.ino, 4096, 2);
    let uploaded_overlay = PayloadRef::new_partial(905, 4096);
    writer
        .stage_payload_slice(file.ino, 0, &uploaded_overlay)
        .expect("set unpublished overlay");
    assert!(
        writer
            .mark_regular_file_overlay_object_uploaded_if_matches(
                file.ino,
                2,
                uploaded_overlay.object_id,
            )
            .expect("mark overlay uploaded"),
        "overlay upload marker must succeed"
    );
    let upload_end = writer
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("upload end");

    apply_projected_remote_range(&writer, &remote, upload_start, upload_end);

    writer
        .unlink(dir.ino, b"final.bin")
        .expect("unlink unpublished replacement");
    let delete_end = writer
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("delete end");

    apply_projected_remote_range(&writer, &remote, upload_end, delete_end);

    let remote_after = remote
        .lookup(remote_dir.ino, b"final.bin")
        .expect("remote must retain last published entry");
    assert_eq!(remote_after.ino, file.ino);
    let remote_attr = remote.get_attr(file.ino).expect("remote attr");
    assert_eq!(remote_attr.size, 4096);
    assert_eq!(remote_attr.committed_size, 4096);
    assert_eq!(remote_attr.content_epoch, 1);
    assert_eq!(remote_attr.committed_content_epoch, 1);
    assert_eq!(
        lookup_object_ids(&remote, file.ino, remote_attr.size).expect("remote object ids"),
        vec![published.object_id]
    );

    assert!(
        writer.get_attr(file.ino).is_err(),
        "local unlink removes inode attr"
    );
    let lifecycle = writer
        .get_inode_lifecycle(file.ino)
        .expect("local lifecycle")
        .expect("deleted-before-publish lifecycle");
    assert_eq!(lifecycle.state, InodeLifecycleState::DeletedBeforePublish);
    assert!(lifecycle.has_published_base);
    assert_eq!(lifecycle.deferred_cleanup_object_ids, vec![905]);
    let pending_deletions = writer.get_pending_deletions().expect("pending deletions");
    assert!(
        pending_deletions
            .iter()
            .any(|(object_id, _timestamp)| *object_id == 905),
        "uploaded unpublished object should be queued for GC"
    );
    assert!(
        pending_deletions
            .iter()
            .all(|(object_id, _timestamp)| *object_id != 904),
        "last published object must remain referenced"
    );
    let pending = writer
        .local
        .read_events_range(upload_start, delete_end)
        .expect("pending rollback");
    apply_self_replay(
        &writer,
        RemoteApplyCoordinator::project_local_batch(&pending).events,
        upload_start,
        delete_end,
        writer
            .local_journal()
            .local_overlay_conflicts()
            .expect("rollback overlay"),
    );
    writer
        .local
        .apply_replica_serving_state_for_pending_replay(&pending)
        .expect("pending rollback replay");
    assert!(
        matches!(
            writer.lookup(dir.ino, b"final.bin"),
            Err(MetaError::EntryNotFound { .. })
        ),
        "rollback echo and pending replay must preserve the local unlink"
    );
    let mut replacement = remote_attr;
    replacement.ino += 100;
    replacement.size = 0;
    replacement.committed_size = 0;
    apply_foreign_batch(
        &writer,
        &[
            MetaEvent::PublishRegularFileBaseSlices {
                ino: replacement.ino,
                chunk_slices: vec![],
            },
            MetaEvent::SetAttr {
                attr: replacement.clone(),
            },
            MetaEvent::AddEntry {
                parent: dir.ino,
                name: b"final.bin".to_vec(),
                entry: DirEntryValue {
                    ino: replacement.ino,
                    kind: FileType::RegularFile,
                },
            },
        ],
        &OverlayConflictSets::default(),
        &HashSet::new(),
    )
    .expect("foreign replacement");
    RemoteApplyCoordinator::new(&writer.local)
        .reconcile_serving_dentries_from_base_with_overlay(
            &HashSet::from([encode_dentry_key(dir.ino, b"final.bin")]),
            &OverlayConflictSets::default(),
        )
        .expect("reconcile foreign replacement");
    assert_eq!(
        writer
            .lookup(dir.ino, b"final.bin")
            .expect("foreign replacement stays visible")
            .ino,
        replacement.ino,
        "local deletion authority must not hide a different foreign inode"
    );
}

#[test]
fn unit_remote_projection_preserves_overlay_publish_path() {
    let (_writer_dir, writer) = temp_pg_engine_for_unit();
    let (_remote_dir, remote) = temp_pg_engine_for_unit();

    let start = writer.local.get_counter(NEXT_EVENT_SEQ).expect("start seq");
    let file = writer
        .create_file(ROOT_INO, b"overlay.bin", 0, 0, 0o644)
        .expect("create overlay file");
    set_file_state(&writer, file.ino, 4096, 1);
    let block = PayloadRef::new_partial(906, 4096);
    writer
        .stage_payload_slice(file.ino, 0, &block)
        .expect("set overlay block");
    assert!(
        writer
            .mark_regular_file_overlay_object_uploaded_if_matches(file.ino, 1, block.object_id)
            .expect("mark overlay uploaded"),
        "uploaded marker must succeed"
    );
    assert!(
        writer
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish overlay to base"),
        "overlay publish must succeed"
    );
    let end = writer.local.get_counter(NEXT_EVENT_SEQ).expect("end seq");

    apply_projected_remote_range(&writer, &remote, start, end);

    let remote_file = remote
        .lookup(ROOT_INO, b"overlay.bin")
        .expect("lookup overlay file");
    let remote_attr = remote.get_attr(remote_file.ino).expect("remote attr");
    assert_eq!(remote_attr.size, 4096);
    assert_eq!(remote_attr.committed_size, 4096);
    assert_eq!(remote_attr.committed_content_epoch, 1);
    assert_eq!(remote_attr.upload_state, UploadState::Ready);
    assert_eq!(
        lookup_object_ids(&remote, remote_file.ino, remote_attr.size)
            .expect("remote overlay object ids"),
        vec![block.object_id]
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_remote_client_reads_committed_blocks_without_local_staged_mirror() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-committed-block-read");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let file = create_published_small_file(&a, ROOT_INO, b"remote.bin", 50_301);
    set_file_state(&a, file.ino, 4096, 2);
    let block = PayloadRef::new_partial(77, 4096);
    a.stage_payload_slice(file.ino, 0, &block)
        .expect("set staged payload slice");
    mark_overlay_objects_uploaded(&a, file.ino, 2, &[block.object_id]);
    assert!(
        a.publish_regular_file_overlay_to_base_if_matches(file.ino, 2)
            .expect("publish committed base graph")
    );
    a.flush_metadata().expect("flush a");

    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"remote.bin",
        Duration::from_secs(10)
    ));
    let remote = b.lookup(ROOT_INO, b"remote.bin").expect("lookup remote");
    assert_eq!(
        lookup_first_object_id(&b, remote.ino)
            .expect("get remote payload slice")
            .expect("remote committed payload slice"),
        77
    );

    assert_eq!(
        lookup_object_ids(&b, remote.ino, 4096).expect("get remote object ids"),
        vec![77]
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_remote_uploading_marker_replication() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-remote-uploading-marker");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let file = a
        .create_file(ROOT_INO, b"uploading.bin", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&a, file.ino, 4096, 1);
    a.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(501, 4096))
        .expect("set staged payload slice");
    a.flush_metadata().expect("flush uploading marker");

    assert!(wait_until(Duration::from_secs(10), || {
        let _ = b.sync_metadata();
        matches!(
            b.lookup(ROOT_INO, b"uploading.bin"),
            Err(MetaError::EntryNotFound { .. })
        )
    }));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_nested_base_graph_publish_visible_on_remote_peer() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-nested-base-graph-publish");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let dir = a
        .create_dir(ROOT_INO, b"nested", 0, 0, 0o755)
        .expect("create nested dir");
    a.flush_metadata().expect("flush nested dir");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"nested",
        Duration::from_secs(10)
    ));

    let file = a
        .create_file(dir.ino, b"leaf.bin", 0, 0, 0o644)
        .expect("create nested file");
    set_file_state(&a, file.ino, 4096, 1);
    let block = PayloadRef::new_partial(511, 4096);
    a.stage_payload_slice(file.ino, 0, &block)
        .expect("set nested block");
    mark_overlay_objects_uploaded(&a, file.ino, 1, &[block.object_id]);
    assert!(
        a.publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish nested base graph")
    );
    a.flush_metadata().expect("flush nested publish");

    assert!(wait_until(Duration::from_secs(12), || {
        let _ = b.sync_metadata();
        match b.lookup(ROOT_INO, b"nested") {
            Ok(remote_dir) => match b.lookup(remote_dir.ino, b"leaf.bin") {
                Ok(remote_file) => b
                    .get_attr(remote_file.ino)
                    .map(|attr| {
                        attr.size == 4096
                            && attr.committed_size == 4096
                            && attr.upload_state == UploadState::Ready
                    })
                    .unwrap_or(false),
                Err(_) => false,
            },
            Err(_) => false,
        }
    }));

    let remote_dir = b.lookup(ROOT_INO, b"nested").expect("lookup remote dir");
    let remote_file = b
        .lookup(remote_dir.ino, b"leaf.bin")
        .expect("lookup remote nested file");
    assert_eq!(
        lookup_object_ids(&b, remote_file.ino, 4096).expect("get remote nested object ids"),
        vec![block.object_id]
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_nested_temp_rename_then_publish_visible_on_remote_peer() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-nested-temp-rename-publish");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let dir = a
        .create_dir(ROOT_INO, b"drafts", 0, 0, 0o755)
        .expect("create drafts dir");
    a.flush_metadata().expect("flush drafts dir");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"drafts",
        Duration::from_secs(10)
    ));

    let file = a
        .create_file(dir.ino, b"temp.bin", 0, 0, 0o644)
        .expect("create temp file");
    a.rename(dir.ino, b"temp.bin", dir.ino, b"final.bin")
        .expect("rename temp to final");
    a.flush_metadata().expect("flush rename");

    assert!(wait_until(Duration::from_secs(12), || {
        let _ = b.sync_metadata();
        match b.lookup(ROOT_INO, b"drafts") {
            Ok(remote_dir) => matches!(
                b.lookup(remote_dir.ino, b"final.bin"),
                Err(MetaError::EntryNotFound { .. })
            ),
            Err(_) => false,
        }
    }));

    let block_size = DEFAULT_BLOCK_SIZE as u64;
    set_file_state(&a, file.ino, block_size + 4096, 1);
    let block0 = PayloadRef::new_full(611, DEFAULT_BLOCK_SIZE);
    let block1 = PayloadRef::new_partial(612, 4096);
    a.stage_payload_slice(file.ino, 0, &block0)
        .expect("set payload slice 0");
    a.stage_payload_slice(file.ino, 1, &block1)
        .expect("set payload slice 1");
    mark_overlay_objects_uploaded(&a, file.ino, 1, &[block0.object_id, block1.object_id]);
    assert!(
        a.publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish renamed nested base graph")
    );
    a.flush_metadata().expect("flush renamed nested base graph");

    assert!(wait_until(Duration::from_secs(12), || {
        let _ = b.sync_metadata();
        match b.lookup(ROOT_INO, b"drafts") {
            Ok(remote_dir) => match b.lookup(remote_dir.ino, b"final.bin") {
                Ok(remote_file) => {
                    let attr_ready = b
                        .get_attr(remote_file.ino)
                        .map(|attr| {
                            attr.size == block_size + 4096
                                && attr.committed_size == block_size + 4096
                                && attr.upload_state == UploadState::Ready
                        })
                        .unwrap_or(false);
                    let blocks_ready = lookup_object_ids(&b, remote_file.ino, block_size + 4096)
                        .map(|object_ids| object_ids == vec![block0.object_id, block1.object_id])
                        .unwrap_or(false);
                    attr_ready && blocks_ready
                }
                Err(_) => false,
            },
            Err(_) => false,
        }
    }));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_remote_update_keeps_old_committed_version_until_switch() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-old-committed-until-switch");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let file = a
        .create_file(ROOT_INO, b"committed.bin", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&a, file.ino, 4096, 1);
    let baseline = PayloadRef::new_partial(701, 4096);
    a.stage_payload_slice(file.ino, 0, &baseline)
        .expect("set baseline block");
    mark_overlay_objects_uploaded(&a, file.ino, 1, &[baseline.object_id]);
    assert!(
        a.publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish baseline base graph")
    );
    a.flush_metadata().expect("flush baseline");

    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"committed.bin",
        Duration::from_secs(10)
    ));
    let remote = b.lookup(ROOT_INO, b"committed.bin").expect("lookup remote");
    assert_eq!(
        lookup_first_object_id(&b, remote.ino)
            .expect("get baseline remote block")
            .expect("baseline remote block"),
        701
    );

    set_file_state(&a, file.ino, 4096, 2);
    let replacement = PayloadRef::new_partial(702, 4096);
    a.stage_payload_slice(file.ino, 0, &replacement)
        .expect("set replacement payload slice");
    a.flush_metadata().expect("flush updating marker");

    assert!(wait_until(Duration::from_secs(10), || {
        let _ = b.sync_metadata();
        b.get_attr(remote.ino)
            .map(|attr| attr.upload_state == UploadState::Updating)
            .unwrap_or(false)
    }));

    let remote_attr = b
        .get_attr(remote.ino)
        .expect("get remote attr after update");
    assert_eq!(remote_attr.upload_state, UploadState::Updating);
    assert_eq!(
        lookup_first_object_id(&b, remote.ino)
            .expect("get remote block after update")
            .expect("remote block after update"),
        701,
        "remote peer must keep serving the previous committed version until publish"
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_publish_switch_is_atomic_across_peers() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-atomic-publish-switch");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let file = a
        .create_file(ROOT_INO, b"atomic.bin", 0, 0, 0o644)
        .expect("create file");
    let block_size = DEFAULT_BLOCK_SIZE as u64;
    set_file_state(&a, file.ino, block_size + 4096, 1);
    let baseline0 = PayloadRef::new_full(801, DEFAULT_BLOCK_SIZE);
    let baseline1 = PayloadRef::new_partial(802, 4096);
    a.stage_payload_slice(file.ino, 0, &baseline0)
        .expect("set baseline block 0");
    a.stage_payload_slice(file.ino, 1, &baseline1)
        .expect("set baseline block 1");
    mark_overlay_objects_uploaded(&a, file.ino, 1, &[baseline0.object_id, baseline1.object_id]);
    assert!(
        a.publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish baseline base graph")
    );
    a.flush_metadata().expect("flush baseline base graph");

    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"atomic.bin",
        Duration::from_secs(10)
    ));
    let remote = b.lookup(ROOT_INO, b"atomic.bin").expect("lookup remote");

    set_file_state(&a, file.ino, block_size + 4096, 2);
    let replacement0 = PayloadRef::new_full(901, DEFAULT_BLOCK_SIZE);
    let replacement1 = PayloadRef::new_partial(902, 4096);
    a.stage_payload_slice(file.ino, 0, &replacement0)
        .expect("set replacement payload slice 0");
    a.stage_payload_slice(file.ino, 1, &replacement1)
        .expect("set replacement payload slice 1");
    a.flush_metadata().expect("flush updating state");

    assert!(wait_until(Duration::from_secs(10), || {
        let _ = b.sync_metadata();
        let object_ids = lookup_object_ids(&b, remote.ino, block_size + 4096).unwrap_or_default();
        object_ids == vec![801, 802]
            && b.get_attr(remote.ino)
                .map(|attr| attr.upload_state == UploadState::Updating)
                .unwrap_or(false)
    }));

    mark_overlay_objects_uploaded(
        &a,
        file.ino,
        2,
        &[replacement0.object_id, replacement1.object_id],
    );
    assert!(
        a.publish_regular_file_overlay_to_base_if_matches(file.ino, 2)
            .expect("publish replacement base graph")
    );
    a.flush_metadata().expect("flush replacement base graph");

    assert!(wait_until(Duration::from_secs(10), || {
        let _ = b.sync_metadata();
        let object_ids = lookup_object_ids(&b, remote.ino, block_size + 4096).unwrap_or_default();
        object_ids == vec![901, 902]
            && b.get_attr(remote.ino)
                .map(|attr| attr.upload_state == UploadState::Ready)
                .unwrap_or(false)
    }));

    assert_eq!(
        lookup_object_ids(&b, remote.ino, block_size + 4096).expect("get remote object ids"),
        vec![901, 902]
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_foreign_events_do_not_block_local_accepted_reads() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_c = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let db_c = dir_c.path().join("meta-c.redb");
    let volume = PgTestVolume::new(&dsn, "pg-foreign-does-not-flush-local");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);
    seed_local(&db_c, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");
    let c = PgMetaEngine::open(&db_c).expect("open c");

    let draft = b
        .create_file(ROOT_INO, b"draft.bin", 0, 0, 0o644)
        .expect("create local draft");
    set_file_state(&b, draft.ino, 4096, 1);
    b.stage_payload_slice(draft.ino, 0, &PayloadRef::new_partial(1001, 4096))
        .expect("set local draft block");

    a.create_dir(ROOT_INO, b"foreign", 0, 0, 0o755)
        .expect("create foreign dir");
    a.flush_metadata().expect("flush foreign dir");

    assert!(wait_until(Duration::from_secs(10), || {
        if let Ok(mut state) = b.pending_state.lock() {
            state.force_flush = false;
            state.last_mutation_at = Some(Instant::now());
        }
        let _ = b.sync_metadata();
        b.lookup(ROOT_INO, b"foreign").is_ok()
    }));

    let local_attr = b.get_attr(draft.ino).expect("get local draft attr");
    assert_eq!(local_attr.size, 4096);
    assert_eq!(local_attr.committed_size, 0);
    assert_eq!(local_attr.upload_state, UploadState::Uploading);
    assert_eq!(
        lookup_first_object_id(&b, draft.ino)
            .expect("get local draft block")
            .expect("local draft block"),
        1001
    );

    if let Ok(mut state) = b.pending_state.lock() {
        state.force_flush = false;
        state.last_mutation_at = Some(Instant::now());
    }
    let _ = c.sync_metadata();
    assert!(
        c.lookup(ROOT_INO, b"draft.bin").is_err(),
        "syncing foreign events on b must not flush its local accepted draft into PG"
    );
    assert!(
        c.lookup(ROOT_INO, b"foreign").is_ok(),
        "foreign namespace convergence should still work while b has local-only accepted state"
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_overlay_allows_unrelated_remote_batches_to_apply() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-overlay-prefix");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let draft = a
        .create_file(ROOT_INO, b"draft.bin", 0, 0, 0o644)
        .expect("create draft");
    let mut draft_attr = a.get_attr(draft.ino).expect("get draft attr");
    draft_attr.size = 4096;
    a.set_attr(&draft_attr).expect("set draft size");
    a.stage_payload_slice(draft.ino, 0, &PayloadRef::new_partial(501, 4096))
        .expect("set draft staged payload slice");
    a.flush_metadata().expect("flush draft namespace");

    b.create_dir(ROOT_INO, b"foreign.txt", 0, 0, 0o755)
        .expect("create foreign");
    b.flush_metadata().expect("flush foreign");

    assert!(wait_until(Duration::from_secs(12), || {
        let _ = a.sync_metadata();
        a.lookup(ROOT_INO, b"foreign.txt").is_ok()
    }));

    let draft_after = a.get_attr(draft.ino).expect("get local draft");
    assert_eq!(draft_after.size, 4096);
    assert_eq!(draft_after.committed_size, 0);
    assert_eq!(
        lookup_first_object_id(&a, draft.ino)
            .expect("get staged draft block")
            .expect("staged draft block exists"),
        501
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_committed_block_applies_despite_local_attr_overlay() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-committed-block-vs-attr-overlay");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let file = a
        .create_file(ROOT_INO, b"remote.bin", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&a, file.ino, 4096, 1);
    a.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(87, 4096))
        .expect("set baseline remote block");
    mark_overlay_objects_uploaded(&a, file.ino, 1, &[87]);
    assert!(
        a.publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish baseline base graph")
    );
    a.flush_metadata().expect("flush create");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"remote.bin",
        Duration::from_secs(10)
    ));

    let b_file = b.lookup(ROOT_INO, b"remote.bin").expect("lookup on b");
    let mut local_attr = b.get_attr(b_file.ino).expect("get local attr");
    local_attr.size = 8192;
    b.set_attr(&local_attr).expect("set local attr overlay");

    set_file_state(&a, file.ino, 4096, 2);
    let block = PayloadRef::new_partial(88, 4096);
    a.stage_payload_slice(file.ino, 0, &block)
        .expect("set staged remote slice");
    mark_overlay_objects_uploaded(&a, file.ino, 2, &[block.object_id]);
    assert!(
        a.publish_regular_file_overlay_to_base_if_matches(file.ino, 2)
            .expect("publish remote slice graph")
    );
    a.flush_metadata().expect("flush remote slice graph");

    assert!(wait_until(Duration::from_secs(12), || {
        let _ = b.sync_metadata();
        lookup_first_object_id(&b, b_file.ino)
            .map(|object_id| object_id == Some(88))
            .unwrap_or(false)
    }));

    assert_eq!(
        lookup_first_object_id(&b, b_file.ino)
            .expect("get committed payload slice on b")
            .expect("committed payload slice visible on b"),
        88
    );

    let attr_after = b.get_attr(b_file.ino).expect("get local attr after sync");
    assert_eq!(
        attr_after.size, 8192,
        "local attr overlay should still mask remote size"
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_conflicting_batch_does_not_block_later_foreign_batch() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let db = dir.path().join("meta.redb");
    let volume = PgTestVolume::new(&dsn, "pg-conflict-gap");
    let info = volume.format_info();
    seed_local(&db, &info);

    let pg = PgMetaEngine::open(&db).expect("open pg");
    let draft = pg
        .create_file(ROOT_INO, b"draft.bin", 0, 0, 0o644)
        .expect("create draft");
    let mut draft_attr = pg.get_attr(draft.ino).expect("get draft attr");
    draft_attr.size = 4096;
    pg.set_attr(&draft_attr).expect("set staged size");
    pg.stage_payload_slice(draft.ino, 0, &PayloadRef::new_partial(601, 4096))
        .expect("set draft block");

    let mut conflicted_attr = draft_attr.clone();
    conflicted_attr.size = 8192;

    let remote_ino = 1_234_567_890u64;
    let remote_attr = InodeAttr::new_dir(remote_ino, ROOT_INO, 0, 0, 0o755);

    let conflict_event = MetaEvent::SetAttr {
        attr: conflicted_attr,
    };
    let add_event = MetaEvent::SetAttr {
        attr: remote_attr.clone(),
    };
    let dentry_event = MetaEvent::AddEntry {
        parent: ROOT_INO,
        name: b"unrelated.txt".to_vec(),
        entry: DirEntryValue {
            ino: remote_ino,
            kind: FileType::Directory,
        },
    };

    let conflict_payload = encode_event(&conflict_event).expect("encode conflict event");
    let add_payload = encode_event(&add_event).expect("encode add attr event");
    let dentry_payload = encode_event(&dentry_event).expect("encode unrelated dentry event");

    run_async(async {
        let (mut client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .map_err(|e| MetaError::Storage(e.to_string()))?;
        let conn_task = tokio::spawn(async move {
            let _ = connection.await;
        });

        let seed_tx = client.transaction().await.unwrap();
        let session =
            crate::pg_engine::PublicationSession::begin(&seed_tx, volume.volume_id).await?;
        seed_tx
            .execute(
                "INSERT INTO event_log (vol, batch_version, event_type, event_payload, client_id) \
                    VALUES ($1, 1, $2, $3, 'manual-foreign')",
                &[&volume.volume_id, &conflict_event.kind(), &conflict_payload],
            )
            .await
            .map_err(|e| MetaError::Storage(format!("insert conflict event failed: {e}")))?;

        seed_tx
            .execute(
                "INSERT INTO event_log (vol, batch_version, event_type, event_payload, client_id) \
                    VALUES ($1, 2, $2, $3, 'manual-foreign'), \
                           ($1, 2, $4, $5, 'manual-foreign')",
                &[
                    &volume.volume_id,
                    &add_event.kind(),
                    &add_payload,
                    &dentry_event.kind(),
                    &dentry_payload,
                ],
            )
            .await
            .map_err(|e| MetaError::Storage(format!("insert remote batch failed: {e}")))?;

        seed_tx
            .execute(
                "UPDATE metadata_state SET version = 2 WHERE vol = $1",
                &[&volume.volume_id],
            )
            .await
            .map_err(|e| {
                MetaError::Storage(format!("advance remote metadata version failed: {e}"))
            })?;
        session.finish(&seed_tx, volume.volume_id).await?;
        seed_tx.commit().await.unwrap();
        drop(client);
        conn_task.abort();
        let _ = conn_task.await;
        Ok(())
    })
    .expect("write synthetic remote batches");

    pg.sync_metadata().expect("sync remote batches");
    let remote = pg
        .lookup(ROOT_INO, b"unrelated.txt")
        .expect("lookup unrelated entry");
    assert_eq!(remote.ino, remote_ino);

    let local = pg
        .get_attr(draft.ino)
        .expect("lookup local draft attr after sync");
    assert_eq!(
        local.size, 4096,
        "conflicting foreign batch should not clobber local overlay"
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_checkpoint_excludes_uncommitted_local_payloads() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-checkpoint-projection");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let file = a
        .create_file(ROOT_INO, b"draft.bin", 0, 0, 0o644)
        .expect("create draft");

    let mut attr = a.get_attr(file.ino).expect("get attr");
    attr.size = 4096;
    attr.mtime = InodeAttr::now_nanos();
    attr.ctime = attr.mtime;
    a.set_attr(&attr).expect("set staged size");
    a.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(42, 4096))
        .expect("set staged payload slice");
    a.flush_metadata().expect("flush a");

    let b = PgMetaEngine::open(&db_b).expect("open b");
    assert!(
        wait_hidden(&b, ROOT_INO, b"draft.bin", Duration::from_secs(10)),
        "checkpoint must keep a brand-new unpublished file hidden from peers"
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_remote_unlink_removes_file_from_namespace_immediately() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-remote-unlink");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    create_published_small_file(&a, ROOT_INO, b"remote-delete.txt", 50_302);
    a.flush_metadata().expect("flush create");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"remote-delete.txt",
        Duration::from_secs(10)
    ));

    a.unlink(ROOT_INO, b"remote-delete.txt")
        .expect("unlink on a");
    a.flush_metadata().expect("flush unlink");

    assert!(wait_until(Duration::from_secs(10), || {
        let _ = b.sync_metadata();
        b.lookup(ROOT_INO, b"remote-delete.txt").is_err()
    }));
    assert!(b.lookup(ROOT_INO, b"remote-delete.txt").is_err());
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_peer_can_unlink_foreign_visible_uploading_entry() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-peer-unlink-uploading");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let file = a
        .create_file(ROOT_INO, b"uploading.bin", 0, 0, 0o644)
        .expect("create uploading file");
    set_file_state(&a, file.ino, 4096, 1);
    a.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(776, 4096))
        .expect("set baseline uploading block");
    mark_overlay_objects_uploaded(&a, file.ino, 1, &[776]);
    assert!(
        a.publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish baseline base graph")
    );
    a.flush_metadata().expect("flush baseline");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"uploading.bin",
        Duration::from_secs(10)
    ));

    set_file_state(&a, file.ino, 4096, 2);
    a.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(777, 4096))
        .expect("set local uploading block");
    a.flush_metadata().expect("flush uploading namespace");

    assert!(wait_until(Duration::from_secs(10), || {
        let _ = b.sync_metadata();
        b.lookup(ROOT_INO, b"uploading.bin")
            .map(|entry| {
                b.get_attr(entry.ino)
                    .map(|attr| attr.upload_state == UploadState::Updating)
                    .unwrap_or(false)
            })
            .unwrap_or(false)
    }));

    b.unlink(ROOT_INO, b"uploading.bin")
        .expect("unlink uploading file on peer");
    b.flush_metadata().expect("flush peer unlink");

    assert!(wait_until(Duration::from_secs(12), || {
        let _ = a.sync_metadata();
        let _ = b.sync_metadata();
        a.lookup(ROOT_INO, b"uploading.bin").is_ok()
            && b.lookup(ROOT_INO, b"uploading.bin").is_err()
    }));
    let local_attr = a
        .get_attr(file.ino)
        .expect("get local attr after peer unlink");
    assert_eq!(local_attr.upload_state, UploadState::Ready);
    assert_eq!(
        lookup_first_object_id(&a, file.ino)
            .expect("get local payload after peer unlink")
            .expect("writer keeps local pending payload after peer unlink"),
        777
    );

    drop(a);
    let reopened = reopen_pg_engine_with_retry(&db_a);
    reopened.sync_metadata().expect("sync reopened a");
    assert!(reopened.lookup(ROOT_INO, b"uploading.bin").is_ok());
    assert_eq!(
        lookup_first_object_id(&reopened, file.ino)
            .expect("get reopened local payload")
            .expect("reopened local payload"),
        777
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_peer_can_rename_foreign_visible_base_entry() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-peer-rename-base");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let file = create_published_small_file(&a, ROOT_INO, b"remote.txt", 50_306);
    a.flush_metadata().expect("flush create");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"remote.txt",
        Duration::from_secs(10)
    ));

    b.rename(ROOT_INO, b"remote.txt", ROOT_INO, b"renamed-by-b.txt")
        .expect("rename on b");
    b.flush_metadata().expect("flush rename on b");

    assert!(wait_until(Duration::from_secs(12), || {
        let _ = a.sync_metadata();
        a.lookup(ROOT_INO, b"remote.txt").is_err()
            && a.lookup(ROOT_INO, b"renamed-by-b.txt")
                .map(|entry| entry.ino == file.ino)
                .unwrap_or(false)
    }));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_peer_can_unlink_foreign_visible_base_entry() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-peer-unlink-base");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    create_published_small_file(&a, ROOT_INO, b"remote.txt", 50_307);
    a.flush_metadata().expect("flush create");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"remote.txt",
        Duration::from_secs(10)
    ));

    b.unlink(ROOT_INO, b"remote.txt").expect("unlink on b");
    b.flush_metadata().expect("flush unlink on b");

    assert!(wait_until(Duration::from_secs(12), || {
        let _ = a.sync_metadata();
        a.lookup(ROOT_INO, b"remote.txt").is_err()
    }));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_reopen_after_peer_unlink_base_recovers_without_discover() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-reopen-peer-unlink-base");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let file = create_published_small_file(&a, ROOT_INO, b"remote.txt", 50_308);
    a.flush_metadata().expect("flush create");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"remote.txt",
        Duration::from_secs(10)
    ));

    b.unlink(ROOT_INO, b"remote.txt").expect("unlink on b");
    b.flush_metadata().expect("flush unlink on b");
    assert!(wait_until(Duration::from_secs(12), || {
        let _ = a.sync_metadata();
        a.lookup(ROOT_INO, b"remote.txt").is_err()
    }));

    drop(a);
    let reopened_a = reopen_pg_engine_with_retry(&db_a);
    assert!(wait_until(Duration::from_secs(12), || {
        let _ = reopened_a.sync_metadata();
        reopened_a.lookup(ROOT_INO, b"remote.txt").is_err()
            && reopened_a.get_attr(file.ino).is_err()
    }));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_own_flush_does_not_skip_earlier_foreign_batch() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-own-flush-gap");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    a.create_dir(ROOT_INO, b"from_a.txt", 0, 0, 0o755)
        .expect("create on a");
    a.flush_metadata().expect("flush a");

    b.create_dir(ROOT_INO, b"from_b.txt", 0, 0, 0o755)
        .expect("create on b");
    b.flush_metadata().expect("flush b");

    assert!(
        wait_visible(&b, ROOT_INO, b"from_a.txt", Duration::from_secs(12)),
        "client B must not skip an earlier foreign batch when it publishes its own batch"
    );
    assert!(
        wait_visible(&a, ROOT_INO, b"from_b.txt", Duration::from_secs(12)),
        "client A should observe client B's batch too"
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_reopen_after_earlier_foreign_batch_gap_recovers_without_discover() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-reopen-gap");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    a.create_dir(ROOT_INO, b"from_a.txt", 0, 0, 0o755)
        .expect("create on a");
    a.flush_metadata().expect("flush a");

    b.create_dir(ROOT_INO, b"from_b.txt", 0, 0, 0o755)
        .expect("create on b");
    b.flush_metadata().expect("flush b");

    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"from_a.txt",
        Duration::from_secs(12)
    ));
    drop(b);

    let reopened_b = reopen_pg_engine_with_retry(&db_b);
    assert!(wait_until(Duration::from_secs(12), || {
        let _ = reopened_b.sync_metadata();
        reopened_b.lookup(ROOT_INO, b"from_a.txt").is_ok()
            && reopened_b.lookup(ROOT_INO, b"from_b.txt").is_ok()
    }));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_two_clients_different_dirs_no_loss() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-dirs");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let dir_a_attr = a
        .create_dir(ROOT_INO, b"client_a", 0, 0, 0o755)
        .expect("a create dir");
    let dir_b_attr = b
        .create_dir(ROOT_INO, b"client_b", 0, 0, 0o755)
        .expect("b create dir");

    for i in 0..20 {
        let name = format!("a_{i:02}.txt");
        a.create_dir(dir_a_attr.ino, name.as_bytes(), 0, 0, 0o755)
            .expect("a create dir");
    }
    for i in 0..20 {
        let name = format!("b_{i:02}.txt");
        b.create_dir(dir_b_attr.ino, name.as_bytes(), 0, 0, 0o755)
            .expect("b create dir");
    }

    a.flush_metadata().expect("flush a");
    b.flush_metadata().expect("flush b");
    let converged = wait_until(Duration::from_secs(20), || {
        let _ = a.flush_metadata();
        let _ = b.flush_metadata();
        let _ = a.sync_metadata();
        let _ = b.sync_metadata();
        a.lookup(ROOT_INO, b"client_a").is_ok()
            && a.lookup(ROOT_INO, b"client_b").is_ok()
            && b.lookup(ROOT_INO, b"client_a").is_ok()
            && b.lookup(ROOT_INO, b"client_b").is_ok()
    });
    assert!(converged);

    let a_client_a = a.lookup(ROOT_INO, b"client_a").expect("a lookup client_a");
    let a_client_b = a.lookup(ROOT_INO, b"client_b").expect("a lookup client_b");
    let b_client_a = b.lookup(ROOT_INO, b"client_a").expect("b lookup client_a");
    let b_client_b = b.lookup(ROOT_INO, b"client_b").expect("b lookup client_b");

    let a_files_in_a = a.readdir(a_client_a.ino).expect("a readdir client_a");
    let a_files_in_b = a.readdir(a_client_b.ino).expect("a readdir client_b");
    let b_files_in_a = b.readdir(b_client_a.ino).expect("b readdir client_a");
    let b_files_in_b = b.readdir(b_client_b.ino).expect("b readdir client_b");

    assert_eq!(
        a_files_in_a.len(),
        20,
        "client A should see all files from A"
    );
    assert_eq!(
        a_files_in_b.len(),
        20,
        "client A should see all files from B"
    );
    assert_eq!(
        b_files_in_a.len(),
        20,
        "client B should see all files from A"
    );
    assert_eq!(
        b_files_in_b.len(),
        20,
        "client B should see all files from B"
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_reopen_after_same_dir_concurrent_writes_recovers_without_discover() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-reopen-samedir");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let shared = a
        .create_dir(ROOT_INO, b"shared", 0, 0, 0o755)
        .expect("create shared dir");
    a.flush_metadata().expect("flush shared");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"shared",
        Duration::from_secs(10)
    ));

    for i in 0..20 {
        let name = format!("a_{i:02}.dat");
        a.create_dir(shared.ino, name.as_bytes(), 0, 0, 0o755)
            .expect("a create dir");
    }
    for i in 0..20 {
        let name = format!("b_{i:02}.dat");
        b.create_dir(shared.ino, name.as_bytes(), 0, 0, 0o755)
            .expect("b create dir");
    }

    a.flush_metadata().expect("flush a");
    b.flush_metadata().expect("flush b");
    assert!(wait_until(Duration::from_secs(20), || {
        let _ = a.flush_metadata();
        let _ = b.flush_metadata();
        let _ = a.sync_metadata();
        let _ = b.sync_metadata();
        a.readdir(shared.ino)
            .map(|v| v.len() == 40)
            .unwrap_or(false)
            && b.readdir(shared.ino)
                .map(|v| v.len() == 40)
                .unwrap_or(false)
    }));

    drop(a);
    drop(b);

    let reopened_a = reopen_pg_engine_with_retry(&db_a);
    let reopened_b = reopen_pg_engine_with_retry(&db_b);
    assert!(wait_until(Duration::from_secs(12), || {
        let _ = reopened_a.sync_metadata();
        let _ = reopened_b.sync_metadata();
        reopened_a
            .lookup(ROOT_INO, b"shared")
            .ok()
            .and_then(|dir| reopened_a.readdir(dir.ino).ok())
            .map(|v| v.len() == 40)
            .unwrap_or(false)
            && reopened_b
                .lookup(ROOT_INO, b"shared")
                .ok()
                .and_then(|dir| reopened_b.readdir(dir.ino).ok())
                .map(|v| v.len() == 40)
                .unwrap_or(false)
    }));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_same_dir_different_files_no_loss() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-samedir");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let shared = a
        .create_dir(ROOT_INO, b"shared", 0, 0, 0o755)
        .expect("create shared dir");
    a.flush_metadata().expect("flush shared");
    assert!(
        wait_visible(&b, ROOT_INO, b"shared", Duration::from_secs(10)),
        "shared dir should become visible on b"
    );

    for i in 0..20 {
        let name = format!("a_{i:02}.dat");
        a.create_dir(shared.ino, name.as_bytes(), 0, 0, 0o755)
            .expect("a create dir");
    }
    for i in 0..20 {
        let name = format!("b_{i:02}.dat");
        b.create_dir(shared.ino, name.as_bytes(), 0, 0, 0o755)
            .expect("b create dir");
    }

    a.flush_metadata().expect("flush a");
    b.flush_metadata().expect("flush b");
    let converged = wait_until(Duration::from_secs(20), || {
        let _ = a.flush_metadata();
        let _ = b.flush_metadata();
        let _ = a.sync_metadata();
        let _ = b.sync_metadata();
        let a_ok = a
            .readdir(shared.ino)
            .map(|v| v.len() >= 40)
            .unwrap_or(false);
        let b_ok = b
            .readdir(shared.ino)
            .map(|v| v.len() >= 40)
            .unwrap_or(false);
        a_ok && b_ok
    });
    assert!(converged);

    let a_entries = a.readdir(shared.ino).expect("a readdir");
    let b_entries = b.readdir(shared.ino).expect("b readdir");
    assert_eq!(a_entries.len(), 40, "A should see all files in shared dir");
    assert_eq!(b_entries.len(), 40, "B should see all files in shared dir");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_concurrent_create_same_name_single_winner() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-concurrent-create");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let barrier = Arc::new(std::sync::Barrier::new(2));
    let a2 = Arc::clone(&a);
    let b2 = Arc::clone(&b);
    let barrier_a = Arc::clone(&barrier);
    let barrier_b = Arc::clone(&barrier);

    let t1 = std::thread::spawn(move || {
        barrier_a.wait();
        let out = a2.create_dir(ROOT_INO, b"race.txt", 0, 0, 0o755);
        if out.is_ok() {
            let _ = a2.flush_metadata();
        }
        out
    });
    let t2 = std::thread::spawn(move || {
        barrier_b.wait();
        let out = b2.create_dir(ROOT_INO, b"race.txt", 0, 0, 0o755);
        if out.is_ok() {
            let _ = b2.flush_metadata();
        }
        out
    });

    let r1 = t1.join().expect("thread a");
    let r2 = t2.join().expect("thread b");

    let ok_count = [r1.is_ok(), r2.is_ok()].into_iter().filter(|v| *v).count();
    assert!(
        ok_count >= 1,
        "at least one client should create race.txt in async sync model"
    );

    a.flush_metadata().expect("flush a");
    b.flush_metadata().expect("flush b");
    assert!(wait_visible(
        &a,
        ROOT_INO,
        b"race.txt",
        Duration::from_secs(12)
    ));
    let entry = a.lookup(ROOT_INO, b"race.txt").expect("lookup race");
    assert!(entry.ino > 0);
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_concurrent_file_vs_dir_same_name_single_winner() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-file-vs-dir-race");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let barrier = Arc::new(std::sync::Barrier::new(2));
    let a2 = Arc::clone(&a);
    let b2 = Arc::clone(&b);
    let barrier_a = Arc::clone(&barrier);
    let barrier_b = Arc::clone(&barrier);

    let t1 = std::thread::spawn(move || {
        barrier_a.wait();
        let out = a2.create_file(ROOT_INO, b"victim", 0, 0, 0o644);
        if out.is_ok() {
            let _ = a2.flush_metadata();
        }
        out.map(|attr| (attr.ino, FileType::RegularFile))
    });
    let t2 = std::thread::spawn(move || {
        barrier_b.wait();
        let out = b2.create_dir(ROOT_INO, b"victim", 0, 0, 0o755);
        if out.is_ok() {
            let _ = b2.flush_metadata();
        }
        out.map(|attr| (attr.ino, FileType::Directory))
    });

    let r1 = t1.join().expect("thread a");
    let r2 = t2.join().expect("thread b");
    assert!(
        r1.is_ok() || r2.is_ok(),
        "at least one side must win the namespace race"
    );

    if let Ok(entry) = a.lookup(ROOT_INO, b"victim") {
        if a.get_attr(entry.ino).map(|attr| attr.kind).ok() == Some(FileType::RegularFile) {
            set_file_state(&a, entry.ino, 64, 1);
            let block = PayloadRef::new_partial(50_320, 64);
            a.stage_payload_slice(entry.ino, 0, &block)
                .expect("set winner block on a");
            mark_overlay_objects_uploaded(&a, entry.ino, 1, &[block.object_id]);
            assert!(
                a.publish_regular_file_overlay_to_base_if_matches(entry.ino, 1)
                    .expect("publish winner on a")
            );
            a.flush_metadata().expect("flush winner on a");
        }
    } else if let Ok(entry) = b.lookup(ROOT_INO, b"victim")
        && b.get_attr(entry.ino).map(|attr| attr.kind).ok() == Some(FileType::RegularFile)
    {
        set_file_state(&b, entry.ino, 64, 1);
        let block = PayloadRef::new_partial(50_321, 64);
        b.stage_payload_slice(entry.ino, 0, &block)
            .expect("set winner block on b");
        mark_overlay_objects_uploaded(&b, entry.ino, 1, &[block.object_id]);
        assert!(
            b.publish_regular_file_overlay_to_base_if_matches(entry.ino, 1)
                .expect("publish winner on b")
        );
        b.flush_metadata().expect("flush winner on b");
    }

    assert!(wait_until(Duration::from_secs(12), || {
        let _ = a.flush_metadata();
        let _ = b.flush_metadata();
        let _ = a.sync_metadata();
        let _ = b.sync_metadata();
        match (a.lookup(ROOT_INO, b"victim"), b.lookup(ROOT_INO, b"victim")) {
            (Ok(ae), Ok(be)) => match (a.get_attr(ae.ino), b.get_attr(be.ino)) {
                (Ok(a_attr), Ok(b_attr)) => ae.ino == be.ino && a_attr.kind == b_attr.kind,
                _ => false,
            },
            _ => false,
        }
    }));

    let a_entry = a.lookup(ROOT_INO, b"victim").expect("a lookup victim");
    let b_entry = b.lookup(ROOT_INO, b"victim").expect("b lookup victim");
    let a_attr = a.get_attr(a_entry.ino).expect("a attr victim");
    let b_attr = b.get_attr(b_entry.ino).expect("b attr victim");
    assert_eq!(a_entry.ino, b_entry.ino);
    assert_eq!(a_attr.kind, b_attr.kind);
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_reopen_after_file_dir_race_recovers_without_discover() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-reopen-file-dir-race");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let barrier = Arc::new(std::sync::Barrier::new(2));
    let a2 = Arc::clone(&a);
    let b2 = Arc::clone(&b);
    let barrier_a = Arc::clone(&barrier);
    let barrier_b = Arc::clone(&barrier);

    let t1 = std::thread::spawn(move || {
        barrier_a.wait();
        let out = a2.create_file(ROOT_INO, b"victim", 0, 0, 0o644);
        if out.is_ok() {
            let _ = a2.flush_metadata();
        }
        out
    });
    let t2 = std::thread::spawn(move || {
        barrier_b.wait();
        let out = b2.create_dir(ROOT_INO, b"victim", 0, 0, 0o755);
        if out.is_ok() {
            let _ = b2.flush_metadata();
        }
        out
    });

    let _ = t1.join().expect("thread a");
    let _ = t2.join().expect("thread b");

    if let Ok(entry) = a.lookup(ROOT_INO, b"victim") {
        if a.get_attr(entry.ino).map(|attr| attr.kind).ok() == Some(FileType::RegularFile) {
            set_file_state(&a, entry.ino, 64, 1);
            let block = PayloadRef::new_partial(50_322, 64);
            a.stage_payload_slice(entry.ino, 0, &block)
                .expect("set winner block on a");
            mark_overlay_objects_uploaded(&a, entry.ino, 1, &[block.object_id]);
            assert!(
                a.publish_regular_file_overlay_to_base_if_matches(entry.ino, 1)
                    .expect("publish winner on a")
            );
            a.flush_metadata().expect("flush winner on a");
        }
    } else if let Ok(entry) = b.lookup(ROOT_INO, b"victim")
        && b.get_attr(entry.ino).map(|attr| attr.kind).ok() == Some(FileType::RegularFile)
    {
        set_file_state(&b, entry.ino, 64, 1);
        let block = PayloadRef::new_partial(50_323, 64);
        b.stage_payload_slice(entry.ino, 0, &block)
            .expect("set winner block on b");
        mark_overlay_objects_uploaded(&b, entry.ino, 1, &[block.object_id]);
        assert!(
            b.publish_regular_file_overlay_to_base_if_matches(entry.ino, 1)
                .expect("publish winner on b")
        );
        b.flush_metadata().expect("flush winner on b");
    }

    assert!(wait_until(Duration::from_secs(12), || {
        let _ = a.flush_metadata();
        let _ = b.flush_metadata();
        let _ = a.sync_metadata();
        let _ = b.sync_metadata();
        match (a.lookup(ROOT_INO, b"victim"), b.lookup(ROOT_INO, b"victim")) {
            (Ok(ae), Ok(be)) => match (a.get_attr(ae.ino), b.get_attr(be.ino)) {
                (Ok(a_attr), Ok(b_attr)) => ae.ino == be.ino && a_attr.kind == b_attr.kind,
                _ => false,
            },
            _ => false,
        }
    }));

    let expected = a.lookup(ROOT_INO, b"victim").expect("winner on a");
    let expected_attr = a.get_attr(expected.ino).expect("winner attr on a");

    drop(a);
    drop(b);

    let reopened_a = reopen_pg_engine_with_retry(&db_a);
    let reopened_b = reopen_pg_engine_with_retry(&db_b);

    assert!(wait_until(Duration::from_secs(12), || {
        let _ = reopened_a.sync_metadata();
        let _ = reopened_b.sync_metadata();
        match (
            reopened_a.lookup(ROOT_INO, b"victim"),
            reopened_b.lookup(ROOT_INO, b"victim"),
        ) {
            (Ok(ae), Ok(be)) => match (reopened_a.get_attr(ae.ino), reopened_b.get_attr(be.ino)) {
                (Ok(a_attr), Ok(b_attr)) => {
                    ae.ino == expected.ino
                        && be.ino == expected.ino
                        && a_attr.kind == expected_attr.kind
                        && b_attr.kind == expected_attr.kind
                }
                _ => false,
            },
            _ => false,
        }
    }));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_concurrent_rename_single_winner() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-concurrent-rename");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");
    a.create_dir(ROOT_INO, b"source.txt", 0, 0, 0o755)
        .expect("seed source");
    a.flush_metadata().expect("flush source");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"source.txt",
        Duration::from_secs(10)
    ));

    let barrier = Arc::new(std::sync::Barrier::new(2));
    let a2 = Arc::clone(&a);
    let b2 = Arc::clone(&b);
    let barrier_a = Arc::clone(&barrier);
    let barrier_b = Arc::clone(&barrier);

    let t1 = std::thread::spawn(move || {
        barrier_a.wait();
        let out = a2.rename(ROOT_INO, b"source.txt", ROOT_INO, b"moved_by_a.txt");
        if out.is_ok() {
            let _ = a2.flush_metadata();
        }
        out
    });
    let t2 = std::thread::spawn(move || {
        barrier_b.wait();
        let out = b2.rename(ROOT_INO, b"source.txt", ROOT_INO, b"moved_by_b.txt");
        if out.is_ok() {
            let _ = b2.flush_metadata();
        }
        out
    });

    let r1 = t1.join().expect("thread a");
    let r2 = t2.join().expect("thread b");
    let ok_count = [r1.is_ok(), r2.is_ok()].into_iter().filter(|v| *v).count();
    assert!(ok_count >= 1, "at least one rename should apply");
    assert!(wait_until(Duration::from_secs(12), || {
        let _ = a.sync_metadata();
        a.lookup(ROOT_INO, b"source.txt").is_err()
    }));
    let a_exists = a.lookup(ROOT_INO, b"moved_by_a.txt").is_ok();
    let b_exists = a.lookup(ROOT_INO, b"moved_by_b.txt").is_ok();
    assert_ne!(a_exists, b_exists, "only one destination name should exist");
    assert!(
        a.lookup(ROOT_INO, b"source.txt").is_err(),
        "source must be gone"
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_reopen_after_remote_rename_overwrite_recovers_without_discover() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-reopen-rename-overwrite");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let src = create_published_small_file(&a, ROOT_INO, b"src.txt", 50_310);
    let dst = create_published_small_file(&a, ROOT_INO, b"dst.txt", 50_311);
    a.flush_metadata().expect("flush seed files");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"src.txt",
        Duration::from_secs(10)
    ));
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"dst.txt",
        Duration::from_secs(10)
    ));

    a.rename(ROOT_INO, b"src.txt", ROOT_INO, b"dst.txt")
        .expect("rename overwrite on a");
    a.flush_metadata().expect("flush rename overwrite");
    assert!(wait_until(Duration::from_secs(10), || {
        let _ = b.sync_metadata();
        b.lookup(ROOT_INO, b"src.txt").is_err()
            && b.lookup(ROOT_INO, b"dst.txt")
                .map(|entry| entry.ino == src.ino)
                .unwrap_or(false)
    }));

    drop(b);
    let reopened_b = reopen_pg_engine_with_retry(&db_b);
    assert!(wait_until(Duration::from_secs(12), || {
        let _ = reopened_b.sync_metadata();
        reopened_b.lookup(ROOT_INO, b"src.txt").is_err()
            && reopened_b
                .lookup(ROOT_INO, b"dst.txt")
                .map(|entry| entry.ino == src.ino)
                .unwrap_or(false)
            && reopened_b.get_attr(dst.ino).is_err()
    }));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_reopen_after_publish_before_local_persist_recovers_without_discover() {
    let Some(dsn) = pg_dsn() else {
        return;
    };
    let _poll_guard = set_test_env("STUDIOFS_PG_SYNC_POLL_SECS", "3600");

    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let db = dir.path().join("meta.redb");
    let volume = PgTestVolume::new(&dsn, "pg-crash-after-publish");
    let info = volume.format_info();
    seed_local(&db, &info);

    let a = PgMetaEngine::open(&db).expect("open a");
    a.create_dir(ROOT_INO, b"draft", 0, 0, 0o755)
        .expect("create local directory");

    let start = a.flushed_event_seq.load(Ordering::SeqCst);
    let end = a
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("read local event cursor before simulating recovery");
    let events = a.local.read_events_range(start, end).expect("local events");
    let _version = a
        .push_event_log_batch_locked(&events)
        .expect("push batch without local persist");

    drop(a);

    let reopened = reopen_pg_engine_with_retry(&db);
    assert!(wait_until(Duration::from_secs(12), || {
        let _ = reopened.sync_metadata();
        reopened.lookup(ROOT_INO, b"draft").is_ok()
            && reopened.flushed_event_seq.load(Ordering::SeqCst)
                == reopened.local.get_counter(NEXT_EVENT_SEQ).unwrap_or(0)
    }));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_reopen_after_publish_then_remote_unlink_recovers_without_discover() {
    let Some(dsn) = pg_dsn() else {
        return;
    };
    let _poll_guard = set_test_env("STUDIOFS_PG_SYNC_POLL_SECS", "3600");

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-crash-publish-then-unlink");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let file = a
        .create_dir(ROOT_INO, b"remote.txt", 0, 0, 0o755)
        .expect("create local entry");
    let start = a.flushed_event_seq.load(Ordering::SeqCst);
    let end = a
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("read local event cursor before unlink recovery");
    let events = a.local.read_events_range(start, end).expect("local events");
    let _version = a
        .push_event_log_batch_locked(&events)
        .expect("push batch without local persist");

    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"remote.txt",
        Duration::from_secs(12)
    ));
    b.rmdir(ROOT_INO, b"remote.txt").expect("peer remove");
    b.flush_metadata().expect("flush peer remove");

    drop(a);

    let reopened_a = reopen_pg_engine_with_retry(&db_a);
    assert!(wait_until(Duration::from_secs(12), || {
        let _ = reopened_a.sync_metadata();
        reopened_a.lookup(ROOT_INO, b"remote.txt").is_err()
            && reopened_a.get_attr(file.ino).is_err()
    }));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_reopen_after_unpublished_local_create_flushes_without_discover() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-reopen-unpublished-create");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    a.create_dir(ROOT_INO, b"draft.txt", 0, 0, 0o755)
        .expect("create local draft");
    drop(a);

    let reopened_a = reopen_pg_engine_with_retry(&db_a);
    assert!(
        reopened_a.replication_backlog().pending_ops > 0,
        "reopen must rebuild pending state for unpublished local events"
    );

    reopened_a
        .flush_metadata()
        .expect("flush restored unpublished events");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"draft.txt",
        Duration::from_secs(12)
    ));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_reopen_after_claimed_batch_crash_flushes_without_discover() {
    let Some(dsn) = pg_dsn() else {
        return;
    };
    let _poll_guard = set_test_env("STUDIOFS_PG_SYNC_POLL_SECS", "3600");

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-reopen-claimed-batch-crash");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    a.create_dir(ROOT_INO, b"draft.txt", 0, 0, 0o755)
        .expect("create local draft");
    let claimed = a
        .local_journal()
        .claim_pending_batch(true)
        .expect("claim pending batch");
    assert!(claimed.event_end > claimed.event_start);
    drop(a);

    let reopened_a = reopen_pg_engine_with_retry(&db_a);
    assert!(
        reopened_a.replication_backlog().pending_ops > 0,
        "reopen must recover a claimed-but-unpublished batch after crash"
    );

    reopened_a.flush_metadata().expect("flush recovered batch");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"draft.txt",
        Duration::from_secs(12)
    ));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_reopen_after_claimed_multi_event_batch_preserves_sequence_without_discover() {
    let Some(dsn) = pg_dsn() else {
        return;
    };
    let _poll_guard = set_test_env("STUDIOFS_PG_SYNC_POLL_SECS", "3600");

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-reopen-claimed-multievent");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let dir = a
        .create_dir(ROOT_INO, b"drafts", 0, 0, 0o755)
        .expect("create drafts dir");
    let file = a
        .create_dir(dir.ino, b"temp.txt", 0, 0, 0o755)
        .expect("create temp dir");
    a.rename(dir.ino, b"temp.txt", dir.ino, b"final.txt")
        .expect("rename temp to final");
    let claimed = a
        .local_journal()
        .claim_pending_batch(true)
        .expect("claim pending batch");
    assert!(claimed.event_end > claimed.event_start);
    drop(a);

    let reopened_a = reopen_pg_engine_with_retry(&db_a);
    reopened_a
        .flush_metadata()
        .expect("flush recovered multi-event batch");

    assert!(wait_until(Duration::from_secs(12), || {
        let _ = b.sync_metadata();
        match b.lookup(ROOT_INO, b"drafts") {
            Ok(dir_entry) => {
                b.lookup(dir_entry.ino, b"temp.txt").is_err()
                    && b.lookup(dir_entry.ino, b"final.txt")
                        .map(|entry| entry.ino == file.ino)
                        .unwrap_or(false)
            }
            Err(_) => false,
        }
    }));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_delete_and_recreate() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-delete-recreate");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let first = a
        .create_dir(ROOT_INO, b"recreate.txt", 0, 0, 0o755)
        .expect("create first");
    a.rmdir(ROOT_INO, b"recreate.txt").expect("remove first");
    let second = a
        .create_dir(ROOT_INO, b"recreate.txt", 0, 0, 0o755)
        .expect("create second");
    assert_ne!(
        first.ino, second.ino,
        "recreated entry should have a new inode in current model"
    );

    a.flush_metadata().expect("flush a");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"recreate.txt",
        Duration::from_secs(10)
    ));
    let on_b = b.lookup(ROOT_INO, b"recreate.txt").expect("lookup on b");
    assert_eq!(on_b.ino, second.ino);
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_rapid_create_delete() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let db = dir.path().join("meta.redb");
    let volume = PgTestVolume::new(&dsn, "pg-rapid-cd");
    seed_local(&db, &volume.format_info());

    let pg = PgMetaEngine::open(&db).expect("open pg");
    for i in 0..200 {
        let name = format!("rapid_{i:03}.tmp");
        pg.create_file(ROOT_INO, name.as_bytes(), 0, 0, 0o644)
            .expect("create");
        pg.unlink(ROOT_INO, name.as_bytes()).expect("unlink");
    }

    let entries = pg.readdir(ROOT_INO).expect("readdir root");
    assert!(
        entries.is_empty(),
        "rapid create/delete should leave root empty"
    );
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_hardlinks_cross_client() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-hardlink");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let file = create_published_small_file(&a, ROOT_INO, b"orig.txt", 50_312);
    a.link(file.ino, ROOT_INO, b"link.txt").expect("hardlink");

    a.flush_metadata().expect("flush a");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"orig.txt",
        Duration::from_secs(10)
    ));
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"link.txt",
        Duration::from_secs(10)
    ));
    let orig = b.lookup(ROOT_INO, b"orig.txt").expect("lookup orig");
    let link = b.lookup(ROOT_INO, b"link.txt").expect("lookup link");
    assert_eq!(orig.ino, link.ino, "hardlink should point to same inode");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_symlinks_cross_client() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-symlink");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let sym = a
        .create_symlink(ROOT_INO, b"my-link", b"target/path.txt", 0, 0)
        .expect("create symlink");
    a.flush_metadata().expect("flush a");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"my-link",
        Duration::from_secs(10)
    ));
    let link = b.lookup(ROOT_INO, b"my-link").expect("lookup symlink");
    assert_eq!(link.ino, sym.ino);
    let target = b.get_symlink_target(link.ino).expect("readlink");
    assert_eq!(target, b"target/path.txt");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_peer_can_update_foreign_visible_symlink_target() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-peer-symlink-update");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let sym = a
        .create_symlink(ROOT_INO, b"shared-link", b"target/a", 0, 0)
        .expect("create symlink on a");
    a.flush_metadata().expect("flush create on a");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"shared-link",
        Duration::from_secs(10)
    ));
    assert_eq!(b.get_symlink_target(sym.ino).unwrap(), b"target/a");

    b.set_symlink_target(sym.ino, b"target/b")
        .expect("update symlink on b");
    b.flush_metadata().expect("flush update on b");

    assert!(wait_until(Duration::from_secs(12), || {
        let _ = a.sync_metadata();
        a.get_symlink_target(sym.ino)
            .map(|target| target == b"target/b")
            .unwrap_or(false)
    }));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_ready_xattr_and_ctime_reach_peer_through_due_flush() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-xattr-due-flush");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let file = create_published_small_file(&a, ROOT_INO, b"shared-file", 77_033);
    a.flush_metadata().expect("flush published file");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"shared-file",
        Duration::from_secs(10)
    ));
    assert_eq!(
        b.get_attr(file.ino).unwrap().upload_state,
        UploadState::Ready
    );

    // From here only A's poll worker may publish: no explicit or forced flush.
    for value in [Some(b"red".to_vec()), None] {
        let before = a.get_attr(file.ino).unwrap().ctime;
        match &value {
            Some(value) => a.set_xattr(file.ino, b"user.color", value, 0).unwrap(),
            None => a.remove_xattr(file.ino, b"user.color").unwrap(),
        }
        assert!(!a.pending_state.lock().unwrap().force_flush);
        let ctime = a.get_attr(file.ino).unwrap().ctime;
        assert!(ctime > before);
        assert!(
            wait_until(Duration::from_secs(30), || {
                let _ = b.sync_metadata();
                b.get_xattr(file.ino, b"user.color").unwrap() == value
                    && b.get_attr(file.ino).unwrap().ctime == ctime
            }),
            "peer must converge on xattr {value:?} and its ctime"
        );
    }
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_local_xattr_overlay_masks_foreign_update_until_flush() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-xattr-overlay-precedence");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let file = create_published_small_file(&a, ROOT_INO, b"shared-file", 77_032);
    a.flush_metadata().expect("flush published file");
    assert!(wait_visible(
        &b,
        ROOT_INO,
        b"shared-file",
        Duration::from_secs(10)
    ));
    let published = b.get_attr(file.ino).unwrap();
    assert_eq!(published.upload_state, UploadState::Ready);
    a.set_xattr(file.ino, b"user.color", b"red", 0)
        .expect("set red xattr on a");
    let red_ctime = a.get_attr(file.ino).unwrap().ctime;
    assert!(red_ctime > published.ctime);
    a.flush_metadata().expect("flush red on a");
    assert!(wait_until(Duration::from_secs(10), || {
        let _ = b.sync_metadata();
        b.get_xattr(file.ino, b"user.color").unwrap().as_deref() == Some(b"red")
            && b.get_attr(file.ino).unwrap().ctime == red_ctime
    }));

    let before_green = b.local_version.load(Ordering::SeqCst);
    b.set_xattr(file.ino, b"user.color", b"blue", 0)
        .expect("set blue xattr on b");

    a.set_xattr(file.ino, b"user.color", b"green", 0)
        .expect("set green xattr on a");
    a.flush_metadata().expect("flush green on a");

    assert!(wait_until(Duration::from_secs(12), || {
        let _ = b.sync_metadata();
        b.local_version.load(Ordering::SeqCst) > before_green
    }));
    assert_eq!(
        b.get_xattr(file.ino, b"user.color").unwrap(),
        Some(b"blue".to_vec()),
        "local xattr overlay should mask foreign base update"
    );

    b.flush_metadata().expect("flush blue on b");

    assert!(wait_until(Duration::from_secs(12), || {
        let _ = a.sync_metadata();
        a.get_xattr(file.ino, b"user.color")
            .map(|value| value == Some(b"blue".to_vec()))
            .unwrap_or(false)
    }));
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_basic_crud() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let db = dir.path().join("meta.redb");
    let volume = PgTestVolume::new(&dsn, "pg-basic-crud");
    seed_local(&db, &volume.format_info());

    let pg = PgMetaEngine::open(&db).expect("open pg");
    let file = pg
        .create_file(ROOT_INO, b"hello.txt", 0, 0, 0o644)
        .expect("create");
    let looked = pg.lookup(ROOT_INO, b"hello.txt").expect("lookup");
    assert_eq!(file.ino, looked.ino);

    pg.rename(ROOT_INO, b"hello.txt", ROOT_INO, b"renamed.txt")
        .expect("rename");
    assert!(pg.lookup(ROOT_INO, b"hello.txt").is_err());
    assert!(pg.lookup(ROOT_INO, b"renamed.txt").is_ok());

    pg.unlink(ROOT_INO, b"renamed.txt").expect("unlink");
    assert!(pg.lookup(ROOT_INO, b"renamed.txt").is_err());

    pg.create_dir(ROOT_INO, b"subdir", 0, 0, 0o755)
        .expect("mkdir");
    pg.rmdir(ROOT_INO, b"subdir").expect("rmdir");
    assert!(pg.lookup(ROOT_INO, b"subdir").is_err());
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_deep_path() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let db = dir.path().join("meta.redb");
    let volume = PgTestVolume::new(&dsn, "pg-deep-path");
    seed_local(&db, &volume.format_info());

    let pg = PgMetaEngine::open(&db).expect("open pg");
    let mut parent = ROOT_INO;
    for n in [b"a", b"b", b"c", b"d", b"e"] {
        let dir = pg.create_dir(parent, n, 0, 0, 0o755).expect("mkdir");
        parent = dir.ino;
    }
    let leaf = pg
        .create_file(parent, b"leaf.txt", 0, 0, 0o644)
        .expect("create leaf");
    let looked = pg.lookup(parent, b"leaf.txt").expect("lookup leaf");
    assert_eq!(leaf.ino, looked.ino);
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_large_directory() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let db = dir.path().join("meta.redb");
    let volume = PgTestVolume::new(&dsn, "pg-large-dir");
    seed_local(&db, &volume.format_info());

    let pg = PgMetaEngine::open(&db).expect("open pg");
    for i in 0..1000 {
        let name = format!("file_{i:04}.dat");
        pg.create_file(ROOT_INO, name.as_bytes(), 0, 0, 0o644)
            .expect("create");
    }
    let entries = pg.readdir(ROOT_INO).expect("readdir");
    assert_eq!(entries.len(), 1000);
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_special_filenames() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir = studiofs_test_support::workspace_target_tempdir("test-");
    let db = dir.path().join("meta.redb");
    let volume = PgTestVolume::new(&dsn, "pg-special-names");
    seed_local(&db, &volume.format_info());

    let pg = PgMetaEngine::open(&db).expect("open pg");
    let names = vec![
        b"file with spaces.txt".to_vec(),
        "файл_тест_日本語.txt".as_bytes().to_vec(),
        format!("{}.txt", "a".repeat(200)).as_bytes().to_vec(),
        b"file...multiple...dots.txt".to_vec(),
        b"-dashstart.txt".to_vec(),
    ];
    for n in &names {
        pg.create_file(ROOT_INO, n, 0, 0, 0o644).expect("create");
    }
    for n in &names {
        assert!(
            pg.lookup(ROOT_INO, n).is_ok(),
            "name should resolve: {:?}",
            n
        );
    }
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_readdir_during_modifications() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-readdir-race");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let writer = std::thread::spawn({
        let a = Arc::clone(&a);
        move || {
            for i in 0..120 {
                let name = format!("w_{i:03}.dat");
                let _ = a.create_file(ROOT_INO, name.as_bytes(), 0, 0, 0o644);
                if i % 3 == 0 {
                    let _ = a.unlink(ROOT_INO, name.as_bytes());
                }
            }
        }
    });

    for _ in 0..80 {
        let _ = b.sync_metadata();
        let _ = b.readdir(ROOT_INO).expect("readdir should not fail");
        std::thread::sleep(Duration::from_millis(10));
    }
    writer.join().expect("writer join");
    b.sync_metadata().expect("final sync");
    let _ = b.readdir(ROOT_INO).expect("final readdir");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_PG_DSN with local postgres"]
fn test_pg_visibility_timing() {
    let Some(dsn) = pg_dsn() else {
        return;
    };

    let dir_a = studiofs_test_support::workspace_target_tempdir("test-");
    let dir_b = studiofs_test_support::workspace_target_tempdir("test-");
    let db_a = dir_a.path().join("meta-a.redb");
    let db_b = dir_b.path().join("meta-b.redb");
    let volume = PgTestVolume::new(&dsn, "pg-vis-timing");
    let info = volume.format_info();
    seed_local(&db_a, &info);
    seed_local(&db_b, &info);

    let a = PgMetaEngine::open(&db_a).expect("open a");
    let b = PgMetaEngine::open(&db_b).expect("open b");

    let mut delays = Vec::new();
    for i in 0..5 {
        let name = format!("vis_{i:02}.dat");
        a.create_dir(ROOT_INO, name.as_bytes(), 0, 0, 0o755)
            .expect("create");
        a.flush_metadata().expect("flush a");
        let start = std::time::Instant::now();
        let mut seen = false;
        for _ in 0..50 {
            b.sync_metadata().expect("sync b");
            if b.lookup(ROOT_INO, name.as_bytes()).is_ok() {
                seen = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(seen, "entry should become visible on peer");
        delays.push(start.elapsed().as_millis() as u64);
    }

    let avg = delays.iter().sum::<u64>() / delays.len() as u64;
    assert!(avg < 5000, "avg visibility delay should stay bounded");
}

#[test]
fn sparse_ready_foreign_publish_preserves_disjoint_base_ranges_when_not_complete() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(ROOT_INO, b"sparse-ready-merge.txt", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&pg, file.ino, (4 * u64::from(DEFAULT_BLOCK_SIZE)) + 4096, 3);
    let local_tail = PayloadRef::new_full(77_055, DEFAULT_BLOCK_SIZE);
    pg.stage_payload_slice(file.ino, 4, &local_tail)
        .expect("stage local tail");
    mark_overlay_objects_uploaded(&pg, file.ino, 3, &[local_tail.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 3)
            .expect("publish local tail"),
        "local sparse tail publish should succeed"
    );
    let start = pg.flushed_event_seq.load(Ordering::SeqCst);
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let local_events = pg
        .local
        .read_events_range(start, end)
        .expect("read local events");
    let projected_self_batch = RemoteApplyCoordinator::project_remote_events(&local_events);
    acknowledge_local_prefix_from_self_batch(&pg, &projected_self_batch)
        .expect("ack local sparse publish");
    assert!(
        pg.local_journal()
            .local_overlay_conflicts()
            .expect("overlay conflicts")
            .block_inodes
            .is_empty(),
        "this reproduces an unprotected peer that already acked its own sparse publish"
    );
    assert_eq!(
        lookup_object_ids(&pg, file.ino, (4 * u64::from(DEFAULT_BLOCK_SIZE)) + 4096)
            .expect("lookup local sparse graph"),
        vec![local_tail.object_id],
        "setup should have a committed sparse tail before the remote peer publishes"
    );

    let remote_middle = PayloadRef::new_full(77_056, DEFAULT_BLOCK_SIZE);
    let remote_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: fixture_payload_slices(2, Some(&remote_middle), PayloadRefState::Published)
            .expect("remote middle slices"),
    };
    let mut remote_attr = pg.get_attr(file.ino).expect("load attr");
    remote_attr.size = (4 * u64::from(DEFAULT_BLOCK_SIZE)) + 4096;
    remote_attr.committed_size = remote_attr.size;
    remote_attr.content_epoch = 4;
    remote_attr.committed_content_epoch = 4;
    remote_attr.upload_state = UploadState::Ready;
    let remote_batch = vec![
        remote_publish,
        MetaEvent::SetAttr {
            attr: remote_attr.clone(),
        },
    ];
    assert!(
        RemoteApplyCoordinator::partial_regular_file_publish_indices(&remote_batch).contains(&0),
        "sparse ready publish payloads do not cover committed EOF"
    );

    apply_foreign_batch(
        &pg,
        &remote_batch,
        &OverlayConflictSets::default(),
        &HashSet::new(),
    )
    .expect("apply sparse ready foreign publish");

    let object_ids = pg
        .lookup_regular_file_slices(file.ino, 0, remote_attr.size)
        .expect("lookup merged sparse graph")
        .into_iter()
        .filter_map(|span| span.payload.map(|payload| payload.object_id))
        .collect::<Vec<_>>();
    assert_eq!(
        object_ids,
        vec![remote_middle.object_id, local_tail.object_id],
        "a sparse ready publish that does not cover committed EOF must not erase disjoint published ranges"
    );
}

#[test]
fn protected_sparse_ready_publish_with_holes_preserves_newer_disjoint_payload() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(ROOT_INO, b"sparse-ready-hole-protected.txt", 0, 0, 0o644)
        .expect("create file");
    let logical_size = u64::from(DEFAULT_CHUNK_SIZE) + 4096;
    set_file_state(&pg, file.ino, logical_size, 5);

    let newer_local_tail = PayloadRef::new_partial(77_155, 4096);
    let tail_block = DEFAULT_CHUNK_SIZE / DEFAULT_BLOCK_SIZE;
    pg.stage_payload_slice(file.ino, tail_block, &newer_local_tail)
        .expect("stage protected local tail");
    mark_overlay_objects_uploaded(&pg, file.ino, 5, &[newer_local_tail.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 5)
            .expect("publish local tail"),
        "local protected tail publish should succeed"
    );

    let older_remote_middle = PayloadRef::new_partial(77_156, 4096);
    let chunk_slices = vec![
        (
            ChunkId(0),
            vec![
                SliceRecord {
                    slice_id: SliceId(0),
                    order: SliceOrder(0),
                    range: SliceRange::new(0, 4096).expect("remote payload range"),
                    payload: Some(older_remote_middle),
                    payload_state: PayloadRefState::Published,
                },
                SliceRecord {
                    slice_id: SliceId(1),
                    order: SliceOrder(1),
                    range: SliceRange::new(4096, DEFAULT_CHUNK_SIZE).expect("remote hole range"),
                    payload: None,
                    payload_state: PayloadRefState::Published,
                },
            ],
        ),
        (
            ChunkId(1),
            vec![SliceRecord {
                slice_id: SliceId(0),
                order: SliceOrder(0),
                range: SliceRange::new(0, 4096).expect("remote eof hole range"),
                payload: None,
                payload_state: PayloadRefState::Published,
            }],
        ),
    ];
    let remote_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices,
    };
    let mut remote_attr = pg.get_attr(file.ino).expect("load attr");
    remote_attr.size = logical_size;
    remote_attr.committed_size = logical_size;
    remote_attr.content_epoch = 6;
    remote_attr.committed_content_epoch = 6;
    remote_attr.upload_state = UploadState::Ready;
    let remote_batch = vec![
        remote_publish,
        MetaEvent::SetAttr {
            attr: remote_attr.clone(),
        },
    ];
    assert!(
        RemoteApplyCoordinator::batch_publish_covers_committed_extent(
            &remote_batch,
            file.ino,
            logical_size,
        ),
        "hole/tombstone slices reproduce the range-complete sparse publish"
    );

    apply_foreign_batch(
        &pg,
        &remote_batch,
        &OverlayConflictSets::default(),
        &HashSet::from([file.ino]),
    )
    .expect("apply protected sparse ready publish");

    let object_ids =
        lookup_object_ids(&pg, file.ino, logical_size).expect("lookup merged sparse graph");
    assert_eq!(
        object_ids,
        vec![older_remote_middle.object_id, newer_local_tail.object_id],
        "range-complete sparse publish with holes must not erase protected disjoint payload ranges"
    );
}

#[test]
fn base_replacement_over_peer_data_in_hole_reads_exactly_publisher_content() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(ROOT_INO, b"sparse-replace.txt", 0, 0, 0o644)
        .expect("create file");
    let logical_size = (4 * u64::from(DEFAULT_BLOCK_SIZE)) + 4096;
    set_file_state(&pg, file.ino, logical_size, 3);
    let local_tail = PayloadRef::new_full(77_255, DEFAULT_BLOCK_SIZE);
    pg.stage_payload_slice(file.ino, 4, &local_tail)
        .expect("stage local tail");
    mark_overlay_objects_uploaded(&pg, file.ino, 3, &[local_tail.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 3)
            .expect("publish local tail")
    );
    let start = pg.flushed_event_seq.load(Ordering::SeqCst);
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let local_events = pg
        .local
        .read_events_range(start, end)
        .expect("read local events");
    acknowledge_local_prefix_from_self_batch(
        &pg,
        &RemoteApplyCoordinator::project_remote_events(&local_events),
    )
    .expect("ack local sparse publish");

    // The publisher's file holds data only in block 2; block 4 is a hole there.
    let remote_middle = PayloadRef::new_full(77_256, DEFAULT_BLOCK_SIZE);
    let mut remote_attr = pg.get_attr(file.ino).expect("load attr");
    remote_attr.size = logical_size;
    remote_attr.committed_size = logical_size;
    remote_attr.content_epoch = 4;
    remote_attr.committed_content_epoch = 4;
    remote_attr.upload_state = UploadState::Ready;
    let remote_batch = vec![
        MetaEvent::ReplaceRegularFileBaseSlices {
            ino: file.ino,
            chunk_slices: fixture_payload_slices(
                2,
                Some(&remote_middle),
                PayloadRefState::Published,
            )
            .expect("remote middle slices"),
        },
        MetaEvent::SetAttr { attr: remote_attr },
    ];
    assert!(
        RemoteApplyCoordinator::partial_regular_file_publish_indices(&remote_batch).is_empty(),
        "a base replacement is never a partial publication"
    );

    apply_foreign_batch(
        &pg,
        &remote_batch,
        &OverlayConflictSets::default(),
        &HashSet::new(),
    )
    .expect("apply base replacement");

    assert_eq!(
        lookup_object_ids(&pg, file.ino, logical_size).expect("lookup replaced graph"),
        vec![remote_middle.object_id],
        "the peer's data in the publisher's hole must read as zeros"
    );
}

#[test]
fn protected_base_replacement_preserves_newer_local_payload() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(ROOT_INO, b"sparse-replace-protected.txt", 0, 0, 0o644)
        .expect("create file");
    let logical_size = u64::from(DEFAULT_CHUNK_SIZE) + 4096;
    set_file_state(&pg, file.ino, logical_size, 5);
    let newer_local_tail = PayloadRef::new_partial(77_355, 4096);
    pg.stage_payload_slice(
        file.ino,
        DEFAULT_CHUNK_SIZE / DEFAULT_BLOCK_SIZE,
        &newer_local_tail,
    )
    .expect("stage protected local tail");
    mark_overlay_objects_uploaded(&pg, file.ino, 5, &[newer_local_tail.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 5)
            .expect("publish local tail")
    );

    let remote_middle = PayloadRef::new_partial(77_356, 4096);
    let mut remote_attr = pg.get_attr(file.ino).expect("load attr");
    remote_attr.size = logical_size;
    remote_attr.committed_size = logical_size;
    remote_attr.content_epoch = 6;
    remote_attr.committed_content_epoch = 6;
    remote_attr.upload_state = UploadState::Ready;
    let remote_batch = vec![
        MetaEvent::ReplaceRegularFileBaseSlices {
            ino: file.ino,
            chunk_slices: vec![(
                ChunkId(0),
                vec![SliceRecord::new(
                    SliceId(0),
                    SliceOrder(0),
                    SliceRange::new(0, 4096).expect("remote payload range"),
                    remote_middle,
                )],
            )],
        },
        MetaEvent::SetAttr { attr: remote_attr },
    ];

    apply_foreign_batch(
        &pg,
        &remote_batch,
        &OverlayConflictSets::default(),
        &HashSet::from([file.ino]),
    )
    .expect("apply protected base replacement");

    assert_eq!(
        lookup_object_ids(&pg, file.ino, logical_size).expect("lookup merged graph"),
        vec![remote_middle.object_id, newer_local_tail.object_id],
        "a replacement must not erase newer protected local authority state"
    );
}

#[test]
fn base_replacement_self_ack_matches_across_tag8_and_tag23() {
    let chunk_slices = vec![(
        ChunkId(0),
        vec![SliceRecord::new(
            SliceId(0),
            SliceOrder(0),
            SliceRange::new(0, 4096).expect("range"),
            PayloadRef::new_partial(77_401, 4096),
        )],
    )];
    let publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: 42,
        chunk_slices: chunk_slices.clone(),
    };
    let replace = MetaEvent::ReplaceRegularFileBaseSlices {
        ino: 42,
        chunk_slices,
    };

    // Capability active: local journal stores tag 8, echoed remote batch carries tag 23.
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(
            std::slice::from_ref(&publish),
            std::slice::from_ref(&replace),
            None,
        )
        .expect("match tag8 local against tag23 echo"),
        Some(1)
    );

    // Capability inactive / opposite encoding: local tag 23 against echoed tag 8.
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(
            std::slice::from_ref(&replace),
            std::slice::from_ref(&publish),
            None,
        )
        .expect("match tag23 local against tag8 echo"),
        Some(1)
    );

    // Unequal slices must not match.
    let different = MetaEvent::ReplaceRegularFileBaseSlices {
        ino: 42,
        chunk_slices: vec![(
            ChunkId(0),
            vec![SliceRecord::new(
                SliceId(1),
                SliceOrder(0),
                SliceRange::new(0, 4096).expect("range"),
                PayloadRef::new_partial(77_402, 4096),
            )],
        )],
    };
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(&[publish], &[different], None)
            .expect("mismatch"),
        None
    );
}

#[test]
fn base_replacement_following_partial_publish_in_same_batch_still_replaces() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(ROOT_INO, b"partial-then-replace.txt", 0, 0, 0o644)
        .expect("create file");
    let logical_size = u64::from(DEFAULT_CHUNK_SIZE) + 4096;
    set_file_state(&pg, file.ino, logical_size, 1);
    let peer_tail = PayloadRef::new_partial(77_410, 4096);
    pg.stage_payload_slice(
        file.ino,
        DEFAULT_CHUNK_SIZE / DEFAULT_BLOCK_SIZE,
        &peer_tail,
    )
    .expect("stage peer tail");
    mark_overlay_objects_uploaded(&pg, file.ino, 1, &[peer_tail.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish peer tail")
    );

    let partial_first = PayloadRef::new_partial(77_411, 4096);
    let remote_replace = PayloadRef::new_partial(77_412, 4096);
    let mut remote_attr = pg.get_attr(file.ino).expect("load attr");
    remote_attr.size = logical_size;
    remote_attr.committed_size = logical_size;
    remote_attr.content_epoch = 2;
    remote_attr.committed_content_epoch = 2;
    remote_attr.upload_state = UploadState::Ready;
    let remote_batch = vec![
        MetaEvent::PublishRegularFileBaseSlices {
            ino: file.ino,
            chunk_slices: vec![(
                ChunkId(0),
                vec![SliceRecord::new(
                    SliceId(0),
                    SliceOrder(0),
                    SliceRange::new(0, 4096).expect("partial range"),
                    partial_first,
                )],
            )],
        },
        MetaEvent::ReplaceRegularFileBaseSlices {
            ino: file.ino,
            chunk_slices: vec![(
                ChunkId(0),
                vec![SliceRecord::new(
                    SliceId(1),
                    SliceOrder(0),
                    SliceRange::new(0, 4096).expect("replace range"),
                    remote_replace,
                )],
            )],
        },
        MetaEvent::SetAttr { attr: remote_attr },
    ];

    apply_foreign_batch(
        &pg,
        &remote_batch,
        &OverlayConflictSets::default(),
        &HashSet::new(),
    )
    .expect("apply batch with partial publish followed by replace");

    assert_eq!(
        lookup_object_ids(&pg, file.ino, logical_size).expect("lookup replaced graph"),
        vec![remote_replace.object_id],
        "ReplaceRegularFileBaseSlices must still replace the whole graph even when preceded by a partial Publish in the same batch"
    );
}

#[test]
fn complete_then_partial_publish_in_same_batch_preserves_each_event_spans() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = pg
        .create_file(ROOT_INO, b"complete-then-partial.txt", 0, 0, 0o644)
        .expect("create file");
    let block = DEFAULT_BLOCK_SIZE;
    let logical_size = 3 * u64::from(block);
    set_file_state(&pg, file.ino, logical_size, 1);
    let record = |slice_id, start, object_id| {
        SliceRecord::new(
            SliceId(slice_id),
            SliceOrder(0),
            SliceRange::new(start, start + block).expect("slice range"),
            PayloadRef::new_full(object_id, block),
        )
    };
    let complete = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: vec![(
            ChunkId(0),
            vec![
                record(1, 0, 77_501),
                record(2, block, 77_502),
                record(3, 2 * block, 77_503),
            ],
        )],
    };
    let partial = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: vec![(ChunkId(0), vec![record(2, block, 77_504)])],
    };
    let mut attr = pg.get_attr(file.ino).expect("load attr");
    attr.size = logical_size;
    attr.committed_size = logical_size;
    attr.content_epoch = 2;
    attr.committed_content_epoch = 2;
    attr.upload_state = UploadState::Ready;
    let batch = vec![complete, partial, MetaEvent::SetAttr { attr }];

    apply_foreign_batch(
        &pg,
        &batch,
        &OverlayConflictSets::default(),
        &HashSet::new(),
    )
    .expect("apply complete then partial publishes");

    assert_eq!(
        lookup_object_ids(&pg, file.ino, logical_size).expect("lookup merged graph"),
        vec![77_501, 77_502, 77_503],
        "the partial event preserves ranges from the earlier complete event"
    );
}

#[test]
fn production_batch_matches_each_publish_to_its_ready_size() {
    use crate::schema::counters::NEXT_EVENT_SEQ;
    use crate::shared_metadata::replication::batching::split_projected_event_batches;

    let (_sender_dir, sender) = temp_pg_engine_for_unit();
    let (_receiver_dir, receiver) = temp_pg_engine_for_unit();
    let file = sender
        .create_file(ROOT_INO, b"publish-size-pairing.txt", 0, 0, 0o644)
        .expect("create sender file");
    let receiver_file = receiver
        .create_file(ROOT_INO, b"publish-size-pairing.txt", 0, 0, 0o644)
        .expect("create receiver file");
    assert_eq!(file.ino, receiver_file.ino);

    let block = DEFAULT_BLOCK_SIZE;
    let short_size = 2 * u64::from(block);
    let event_start = sender
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("read initial event sequence");
    set_file_state(&sender, file.ino, short_size, 1);
    for (index, object_id) in [(0, 78_001), (1, 78_002)] {
        sender
            .stage_payload_slice(file.ino, index, &PayloadRef::new_full(object_id, block))
            .expect("stage complete short version");
    }
    mark_overlay_objects_uploaded(&sender, file.ino, 1, &[78_001, 78_002]);
    assert!(
        sender
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish complete short version")
    );

    let extended_size = 5 * u64::from(block);
    set_file_state(&sender, file.ino, extended_size, 2);
    sender
        .stage_payload_slice(file.ino, 4, &PayloadRef::new_full(78_005, block))
        .expect("stage sparse extension");
    mark_overlay_objects_uploaded(&sender, file.ino, 2, &[78_005]);
    assert!(
        sender
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 2)
            .expect("publish sparse extension")
    );

    let event_end = sender
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("read final event sequence");
    let journal_events = sender
        .local
        .read_events_range(event_start, event_end)
        .expect("read publisher journal events");
    let projected = RemoteApplyCoordinator::project_local_batch(&journal_events);
    let mut oversized_span = None;
    let batches = split_projected_event_batches(
        projected.events,
        "publisher",
        i64::MAX,
        &mut oversized_span,
        false,
    )
    .expect("form production event batches");
    assert_eq!(batches.len(), 1, "both publications must share one batch");
    let batch = batches[0]
        .events
        .iter()
        .map(|event| event.event.clone())
        .collect::<Vec<_>>();
    let publications = batch
        .iter()
        .filter(|event| matches!(event, MetaEvent::PublishRegularFileBaseSlices { .. }))
        .count();
    assert_eq!(publications, 2);

    let stale_attr = {
        let mut attr = receiver
            .get_attr(receiver_file.ino)
            .expect("load receiver attr");
        attr.size = 5 * u64::from(block);
        attr.committed_size = attr.size;
        attr.content_epoch = 10;
        attr.committed_content_epoch = 10;
        attr.upload_state = UploadState::Ready;
        attr
    };
    let stale_slices = (0_u32..5)
        .map(|index| {
            SliceRecord::new(
                SliceId(u64::from(index)),
                SliceOrder(0),
                SliceRange::new(index * block, (index + 1) * block).expect("stale range"),
                PayloadRef::new_full(79_000 + u64::from(index), block),
            )
        })
        .collect();
    apply_foreign_batch(
        &receiver,
        &[
            MetaEvent::PublishRegularFileBaseSlices {
                ino: receiver_file.ino,
                chunk_slices: vec![(ChunkId(0), stale_slices)],
            },
            MetaEvent::SetAttr { attr: stale_attr },
        ],
        &OverlayConflictSets::default(),
        &HashSet::new(),
    )
    .expect("seed stale receiver base");

    apply_foreign_batch(
        &receiver,
        &batch,
        &OverlayConflictSets::default(),
        &HashSet::new(),
    )
    .expect("apply production-formed publication batch");

    assert_eq!(
        lookup_object_ids(&receiver, file.ino, extended_size).expect("lookup applied graph"),
        vec![78_001, 78_002, 78_005],
        "the short complete publish replaces stale prefix and the later sparse publish keeps those spans"
    );
}

#[test]
fn sparse_ready_self_batch_preserves_imported_disjoint_base_ranges_when_not_complete() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(ROOT_INO, b"sparse-ready-self-merge.txt", 0, 0, 0o644)
        .expect("create file");
    let logical_size = (4 * u64::from(DEFAULT_BLOCK_SIZE)) + 4096;
    set_file_state(&pg, file.ino, logical_size, 3);

    let imported_tail = PayloadRef::new_full(77_057, DEFAULT_BLOCK_SIZE);
    let imported_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: fixture_payload_slices(4, Some(&imported_tail), PayloadRefState::Published)
            .expect("imported tail slices"),
    };
    pg.local
        .apply_replica_events_to_base_preserving_protected_base_ranges(
            std::slice::from_ref(&imported_publish),
            &HashSet::from([file.ino]),
        )
        .expect("seed imported sparse tail");
    assert_eq!(
        lookup_object_ids(&pg, file.ino, logical_size).expect("lookup imported graph"),
        vec![imported_tail.object_id],
        "setup should have an imported sparse tail before self replay"
    );

    let local_middle = PayloadRef::new_full(77_058, DEFAULT_BLOCK_SIZE);
    let local_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: fixture_payload_slices(2, Some(&local_middle), PayloadRefState::Published)
            .expect("local middle slices"),
    };
    let mut local_attr = pg.get_attr(file.ino).expect("load attr");
    local_attr.size = logical_size;
    local_attr.committed_size = local_attr.size;
    local_attr.content_epoch = 4;
    local_attr.committed_content_epoch = 4;
    local_attr.upload_state = UploadState::Ready;
    let self_batch = vec![
        local_publish,
        MetaEvent::SetAttr {
            attr: local_attr.clone(),
        },
    ];
    assert!(
        RemoteApplyCoordinator::partial_regular_file_publish_indices(&self_batch).contains(&0),
        "self sparse publish payloads do not cover committed EOF"
    );

    apply_visible_self_batch(&pg, &self_batch).expect("apply visible self sparse publish");

    let object_ids =
        lookup_object_ids(&pg, file.ino, logical_size).expect("lookup merged sparse graph");
    assert_eq!(
        object_ids,
        vec![local_middle.object_id, imported_tail.object_id],
        "a sparse self publish that does not cover committed EOF must not erase imported disjoint ranges"
    );
}

#[test]
fn sparse_ready_self_batch_with_holes_preserves_disjoint_payload_ranges() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(ROOT_INO, b"sparse-ready-self-hole-merge.txt", 0, 0, 0o644)
        .expect("create file");
    let logical_size = u64::from(DEFAULT_CHUNK_SIZE) + 4096;
    set_file_state(&pg, file.ino, logical_size, 5);

    let existing_tail = PayloadRef::new_partial(77_159, 4096);
    let tail_block = DEFAULT_CHUNK_SIZE / DEFAULT_BLOCK_SIZE;
    pg.stage_payload_slice(file.ino, tail_block, &existing_tail)
        .expect("stage existing tail");
    mark_overlay_objects_uploaded(&pg, file.ino, 5, &[existing_tail.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 5)
            .expect("publish existing tail"),
        "existing sparse tail publish should succeed"
    );
    assert_eq!(
        lookup_object_ids(&pg, file.ino, logical_size).expect("lookup setup graph"),
        vec![existing_tail.object_id],
        "setup should have a disjoint tail before self replay"
    );

    let local_head = PayloadRef::new_partial(77_160, 4096);
    let local_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: vec![
            (
                ChunkId(0),
                vec![
                    SliceRecord {
                        slice_id: SliceId(0),
                        order: SliceOrder(0),
                        range: SliceRange::new(0, 4096).expect("head payload range"),
                        payload: Some(local_head),
                        payload_state: PayloadRefState::Published,
                    },
                    SliceRecord {
                        slice_id: SliceId(1),
                        order: SliceOrder(1),
                        range: SliceRange::new(4096, DEFAULT_CHUNK_SIZE).expect("first hole range"),
                        payload: None,
                        payload_state: PayloadRefState::Published,
                    },
                ],
            ),
            (
                ChunkId(1),
                vec![SliceRecord {
                    slice_id: SliceId(0),
                    order: SliceOrder(0),
                    range: SliceRange::new(0, 4096).expect("eof hole range"),
                    payload: None,
                    payload_state: PayloadRefState::Published,
                }],
            ),
        ],
    };
    let mut local_attr = pg.get_attr(file.ino).expect("load attr");
    local_attr.size = logical_size;
    local_attr.committed_size = logical_size;
    local_attr.content_epoch = 6;
    local_attr.committed_content_epoch = 6;
    local_attr.upload_state = UploadState::Ready;
    let self_batch = vec![
        local_publish,
        MetaEvent::SetAttr {
            attr: local_attr.clone(),
        },
    ];
    assert!(
        RemoteApplyCoordinator::batch_publish_covers_committed_extent(
            &self_batch,
            file.ino,
            logical_size,
        ),
        "hole/tombstone slices reproduce the range-complete sparse publish"
    );
    assert!(
        RemoteApplyCoordinator::partial_regular_file_publish_indices(&self_batch).contains(&0),
        "range-complete sparse self publish is still partial when payloads do not cover committed EOF"
    );

    apply_visible_self_batch(&pg, &self_batch)
        .expect("apply visible self sparse publish with holes");

    let object_ids =
        lookup_object_ids(&pg, file.ino, logical_size).expect("lookup merged sparse graph");
    assert_eq!(
        object_ids,
        vec![local_head.object_id, existing_tail.object_id],
        "a sparse self publish with holes must not erase disjoint published payload ranges"
    );
}

#[test]
fn stale_self_publish_does_not_fill_truncate_tombstone() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = pg
        .create_file(ROOT_INO, b"stale-self-publish.bin", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&pg, file.ino, 0x2000, 3);

    let publish = |object_id, end, tombstone_from: Option<u32>| {
        let mut slices = vec![SliceRecord {
            slice_id: SliceId(0),
            order: SliceOrder(0),
            range: SliceRange::new(0, end).expect("payload range"),
            payload: Some(PayloadRef::new_partial(object_id, end)),
            payload_state: PayloadRefState::Published,
        }];
        slices.extend(tombstone_from.map(|start| SliceRecord {
            slice_id: SliceId(1),
            order: SliceOrder(1),
            range: SliceRange::new(start, DEFAULT_CHUNK_SIZE).expect("tombstone range"),
            payload: None,
            payload_state: PayloadRefState::Published,
        }));
        MetaEvent::PublishRegularFileBaseSlices {
            ino: file.ino,
            chunk_slices: vec![(ChunkId(0), slices)],
        }
    };
    pg.local
        .apply_replica_events_to_base_preserving_protected_base_ranges(
            &[publish(77_302, 0x1000, Some(0x1000))],
            &HashSet::new(),
        )
        .expect("seed truncated base");

    // The publish from before the truncate reaches this client after the truncate.
    let stale_batch = vec![publish(77_301, 0x2000, None)];
    assert!(
        RemoteApplyCoordinator::partial_regular_file_publish_indices(&stale_batch).contains(&0),
        "a publish without a ready attr takes the partial merge path"
    );
    apply_visible_self_batch(&pg, &stale_batch).expect("apply stale self publish");

    let payload_ranges = pg
        .lookup_regular_file_slices(file.ino, 0, 0x2000)
        .expect("lookup graph")
        .into_iter()
        .filter_map(|span| {
            span.payload
                .map(|payload| (payload.object_id, span.range.start, span.range.end))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        payload_ranges,
        vec![(77_302, 0, 0x1000)],
        "a stale self publish must not bring back bytes removed by a truncate"
    );
}

#[test]
fn stale_complete_self_publish_does_not_rewind_newer_local_base() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = create_published_small_file(&pg, ROOT_INO, b"stale-complete.bin", 77_310);
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let publish = |object_id, size: u32, epoch| {
        set_file_state(&pg, file.ino, u64::from(size), epoch);
        pg.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(object_id, size))
            .unwrap();
        mark_overlay_objects_uploaded(&pg, file.ino, epoch, &[object_id]);
        assert!(
            pg.publish_regular_file_overlay_to_base_if_matches(file.ino, epoch)
                .unwrap()
        );
    };
    publish(77_311, 0x2000, 4);
    let stale_end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    publish(77_312, 0x1000, 5);
    let local_attr = pg.get_attr(file.ino).unwrap();
    let base_attr = pg.local.get_base_attr(file.ino).unwrap();
    assert_ne!(
        base_attr.as_ref().map(|attr| attr.committed_content_epoch),
        Some(5),
        "local publication must leave base attributes for replay"
    );

    // A complete publish takes the replacing merge path, not the partial one.
    let stale_batch = RemoteApplyCoordinator::project_local_batch(
        &pg.local.read_events_range(start, stale_end).unwrap(),
    )
    .events;
    assert!(
        RemoteApplyCoordinator::partial_regular_file_publish_indices(&stale_batch).is_empty(),
        "the stale publish must cover its committed extent"
    );
    apply_visible_self_batch(&pg, &stale_batch).expect("apply stale self publish");

    assert_eq!(
        pg.local.get_base_attr(file.ino).unwrap(),
        base_attr,
        "an older self publication must not rewind base attributes beside the preserved graph"
    );
    assert_eq!(pg.get_attr(file.ino).unwrap(), local_attr);
    assert_eq!(
        lookup_object_ids(&pg, file.ino, 0x1000).expect("lookup graph"),
        vec![77_312],
        "a stale self publish must not rewind the newer local base graph"
    );
}

#[test]
fn older_self_publish_preserves_later_local_same_epoch_same_size_graph() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = create_published_small_file(&pg, ROOT_INO, b"same-epoch-local-rewrite.bin", 77_316);
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    pg.local_journal().persist_flushed_event_seq(start).unwrap();
    let mut first_end = 0;
    for object_id in [77_317, 77_318] {
        if object_id == 77_318 {
            let mut attr = pg.get_attr(file.ino).unwrap();
            attr.mode = 0o600;
            pg.set_attr(&attr).unwrap();
        }
        set_file_state(&pg, file.ino, 152, 2);
        pg.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(object_id, 152))
            .unwrap();
        mark_overlay_objects_uploaded(&pg, file.ino, 2, &[object_id]);
        assert!(
            pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 2)
                .unwrap()
        );
        if first_end == 0 {
            first_end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
        }
    }
    let latest_attr = pg.get_attr(file.ino).unwrap();
    pg.local
        .apply_replica_events_to_base(&[MetaEvent::SetAttr {
            attr: latest_attr.clone(),
        }])
        .unwrap();
    let batch = RemoteApplyCoordinator::project_local_batch(
        &pg.local.read_events_range(start, first_end).unwrap(),
    );
    pg.local_journal()
        .apply_replay_page_atomically(
            vec![DecodedReplayBatch {
                batch_version: 20,
                events: batch.events,
                is_self_batch: true,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 19,
                current_namespace_version: 0,
                flushed_event_seq: start,
                next_event_seq: pg.local.get_counter(NEXT_EVENT_SEQ).unwrap(),
                initial_overlay: OverlayConflictSets::default(),
            },
        )
        .unwrap();
    assert_eq!(
        pg.local.get_base_attr(file.ino).unwrap(),
        Some(latest_attr),
        "a superseded same-epoch publication must preserve newer base attributes too"
    );
    assert_eq!(
        lookup_object_ids(&pg, file.ino, 152).unwrap(),
        vec![77_318],
        "the local journal proves a later publication already installed this exact base"
    );
}

#[test]
fn stale_same_epoch_self_publish_does_not_rewind_later_append() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let mut attr = pg
        .create_file(ROOT_INO, b"stale-self-append.bin", 0, 0, 0o644)
        .unwrap();
    attr.size = 8192;
    attr.committed_size = 8192;
    attr.content_epoch = 5;
    attr.committed_content_epoch = 5;
    attr.upload_state = UploadState::Ready;
    pg.set_attr(&attr).unwrap();
    let publish = |object_id, end| MetaEvent::PublishRegularFileBaseSlices {
        ino: attr.ino,
        chunk_slices: vec![(
            ChunkId(0),
            vec![SliceRecord {
                slice_id: SliceId(0),
                order: SliceOrder(0),
                range: SliceRange::new(0, end).unwrap(),
                payload: Some(PayloadRef::new_partial(object_id, end)),
                payload_state: PayloadRefState::Published,
            }],
        )],
    };
    pg.local
        .apply_replica_events_to_base(&[publish(77_315, 8192)])
        .unwrap();
    let mut stale = attr.clone();
    stale.size = 4096;
    stale.committed_size = 4096;
    apply_visible_self_batch(
        &pg,
        &[publish(77_314, 4096), MetaEvent::SetAttr { attr: stale }],
    )
    .unwrap();
    assert_eq!(
        lookup_object_ids(&pg, attr.ino, 8192).unwrap(),
        vec![77_315],
        "append publication may grow the base without advancing its committed epoch"
    );
}

#[test]
fn sparse_ready_foreign_publish_sets_serving_size_when_payload_graph_is_partial() {
    let (_writer_dir, writer) = temp_pg_engine_for_unit();
    let (_remote_dir, remote) = temp_pg_engine_for_unit();

    let seed_start = writer
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("seed start");
    let file = writer
        .create_file(ROOT_INO, b"sparse-partial-serving-size.bin", 0, 0, 0o644)
        .expect("create sparse file");
    set_file_state(&writer, file.ino, 233, 1);
    let head = PayloadRef::new_partial(77_070, 233);
    writer
        .stage_payload_slice(file.ino, 0, &head)
        .expect("stage sparse head");
    mark_overlay_objects_uploaded(&writer, file.ino, 1, &[head.object_id]);
    assert!(
        writer
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish sparse head"),
        "initial sparse head publish should succeed"
    );
    let seed_end = writer.local.get_counter(NEXT_EVENT_SEQ).expect("seed end");
    apply_projected_remote_range(&writer, &remote, seed_start, seed_end);

    let remote_file = remote
        .lookup(ROOT_INO, b"sparse-partial-serving-size.bin")
        .expect("lookup remote sparse file");
    let seeded_attr = remote.get_attr(remote_file.ino).expect("load seeded attr");
    assert_eq!(seeded_attr.size, 233);

    let sparse_start = seed_end;
    let logical_size = (2 * u64::from(DEFAULT_BLOCK_SIZE)) + 4096;
    set_file_state(&writer, file.ino, logical_size, 2);
    let tail = PayloadRef::new_partial(77_071, 4096);
    writer
        .stage_payload_slice(file.ino, 2, &tail)
        .expect("stage sparse tail");
    mark_overlay_objects_uploaded(&writer, file.ino, 2, &[tail.object_id]);
    assert!(
        writer
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 2)
            .expect("publish sparse tail"),
        "sparse tail publish should succeed"
    );
    let sparse_end = writer
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("sparse end");

    apply_projected_remote_range(&writer, &remote, sparse_start, sparse_end);

    let remote_attr = remote.get_attr(remote_file.ino).expect("load remote attr");
    assert_eq!(
        remote_attr.size, logical_size,
        "sparse Ready publish must advance peer serving size even when the publish graph has holes"
    );
    assert_eq!(remote_attr.committed_size, logical_size);
    assert_eq!(
        lookup_object_ids(&remote, remote_file.ino, logical_size)
            .expect("lookup remote sparse graph"),
        vec![head.object_id, tail.object_id]
    );
}

#[test]
fn metadata_only_sparse_extend_replay_advances_peer_logical_size() {
    let (_writer_dir, writer) = temp_pg_engine_for_unit();
    let (_remote_dir, remote) = temp_pg_engine_for_unit();
    let block_size = u64::from(DEFAULT_BLOCK_SIZE);

    let seed_start = writer
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("seed start");
    let file = writer
        .create_file(ROOT_INO, b"sparse-metadata-only-extend.bin", 0, 0, 0o644)
        .expect("create sparse file");
    let old_size = block_size + 64;
    set_file_state(&writer, file.ino, old_size, 1);
    let head = PayloadRef::new_full(77_090, DEFAULT_BLOCK_SIZE);
    let tail = PayloadRef::new_partial(77_091, 64);
    writer
        .stage_payload_slice(file.ino, 0, &head)
        .expect("stage head");
    writer
        .stage_payload_slice(file.ino, 1, &tail)
        .expect("stage tail");
    mark_overlay_objects_uploaded(&writer, file.ino, 1, &[head.object_id, tail.object_id]);
    assert!(
        writer
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .expect("publish initial sparse file"),
        "initial sparse publish should succeed"
    );
    let seed_end = writer.local.get_counter(NEXT_EVENT_SEQ).expect("seed end");
    apply_projected_remote_range(&writer, &remote, seed_start, seed_end);

    let remote_file = remote
        .lookup(ROOT_INO, b"sparse-metadata-only-extend.bin")
        .expect("lookup seeded file");
    assert_eq!(
        remote.get_attr(remote_file.ino).expect("seeded attr").size,
        old_size
    );

    let extend_start = seed_end;
    let logical_size = (2 * block_size) + 123;
    set_file_state(&writer, file.ino, logical_size, 2);
    assert!(
        writer
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 2)
            .expect("publish metadata-only sparse extend"),
        "metadata-only sparse extend should publish"
    );
    let extend_end = writer
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("extend end");

    apply_projected_remote_range(&writer, &remote, extend_start, extend_end);

    let remote_attr = remote.get_attr(remote_file.ino).expect("extended attr");
    assert_eq!(
        remote_attr.size, logical_size,
        "metadata-only sparse extend must advance peer serving size"
    );
    assert_eq!(
        remote_attr.committed_size, logical_size,
        "metadata-only sparse extend must advance peer committed EOF"
    );
    assert_eq!(
        lookup_object_ids(&remote, remote_file.ino, logical_size)
            .expect("lookup sparse graph after metadata-only extend"),
        vec![head.object_id, tail.object_id]
    );
}

#[test]
fn ready_complete_publish_preserved_base_ranges_sets_remote_serving_size() {
    let (_dir, pg) = temp_pg_engine_for_unit();

    let file = pg
        .create_file(ROOT_INO, b"protected-ready-preserved-size.txt", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&pg, file.ino, 446, 4);
    let local_payload = PayloadRef::new_partial(77_083, 446);
    pg.stage_payload_slice(file.ino, 0, &local_payload)
        .expect("stage local payload");
    mark_overlay_objects_uploaded(&pg, file.ino, 4, &[local_payload.object_id]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 4)
            .expect("publish local payload"),
        "local payload publish should succeed"
    );

    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay conflicts");
    let remote_full = PayloadRef::new_partial(77_084, 227);
    let remote_publish = MetaEvent::PublishRegularFileBaseSlices {
        ino: file.ino,
        chunk_slices: vec![(
            ChunkId(0),
            vec![SliceRecord {
                slice_id: SliceId(0),
                order: SliceOrder(0),
                range: SliceRange::new(0, 227).expect("remote full range"),
                payload: Some(remote_full),
                payload_state: PayloadRefState::Published,
            }],
        )],
    };
    let mut ready_attr = pg.get_attr(file.ino).expect("load current attr");
    ready_attr.size = 227;
    ready_attr.committed_size = 227;
    ready_attr.content_epoch = 4;
    ready_attr.committed_content_epoch = 4;
    ready_attr.upload_state = UploadState::Ready;

    apply_foreign_batch(
        &pg,
        &[
            remote_publish,
            MetaEvent::SetAttr {
                attr: ready_attr.clone(),
            },
        ],
        &overlay,
        &HashSet::from([file.ino]),
    )
    .expect("apply ready foreign publish");

    let served = pg.get_attr(file.ino).expect("load served attr");
    assert_eq!(
        served.size, ready_attr.size,
        "full Ready foreign publish must set remote serving size even when protected base ranges are preserved"
    );
}

#[test]
fn unit_remote_projection_converges_nested_rename_overwrite_to_source_inode() {
    let (_writer_dir, writer) = temp_pg_engine_for_unit();
    let (_remote_dir, remote) = temp_pg_engine_for_unit();
    let block_size = DEFAULT_BLOCK_SIZE as u64;

    let seed_start = writer
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("seed start");
    let dir = writer
        .create_dir(ROOT_INO, b"shared", 0, 0, 0o755)
        .expect("create dir");
    let old = writer
        .create_file(dir.ino, b"final.bin", 0, 0, 0o644)
        .expect("create old final");
    set_file_state(&writer, old.ino, 4096, 1);
    let old_block = PayloadRef::new_partial(901, 4096);
    writer
        .stage_payload_slice(old.ino, 0, &old_block)
        .expect("set old block");
    mark_overlay_objects_uploaded(&writer, old.ino, 1, &[old_block.object_id]);
    assert!(
        writer
            .publish_regular_file_overlay_to_base_if_matches(old.ino, 1)
            .expect("publish old base graph"),
        "old base graph publish must succeed"
    );
    let seed_end = writer.local.get_counter(NEXT_EVENT_SEQ).expect("seed end");

    apply_projected_remote_range(&writer, &remote, seed_start, seed_end);

    let remote_dir = remote.lookup(ROOT_INO, b"shared").expect("lookup dir");
    let remote_old = remote
        .lookup(remote_dir.ino, b"final.bin")
        .expect("lookup seeded final");
    assert_eq!(remote_old.ino, old.ino);

    let replace_start = seed_end;
    let temp = writer
        .create_file(dir.ino, b"temp.bin", 0, 0, 0o644)
        .expect("create replacement temp");
    set_file_state(&writer, temp.ino, block_size + 4096, 2);
    let new_block0 = PayloadRef::new_full(902, DEFAULT_BLOCK_SIZE);
    let new_block1 = PayloadRef::new_partial(903, 4096);
    writer
        .stage_payload_slice(temp.ino, 0, &new_block0)
        .expect("set replacement payload slice 0");
    writer
        .stage_payload_slice(temp.ino, 1, &new_block1)
        .expect("set replacement payload slice 1");
    mark_overlay_objects_uploaded(
        &writer,
        temp.ino,
        2,
        &[new_block0.object_id, new_block1.object_id],
    );
    assert!(
        writer
            .publish_regular_file_overlay_to_base_if_matches(temp.ino, 2)
            .expect("publish replacement temp"),
        "replacement temp publish must succeed"
    );
    writer
        .rename(dir.ino, b"temp.bin", dir.ino, b"final.bin")
        .expect("rename replacement over final");
    let replace_end = writer
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("replace end");

    apply_projected_remote_range(&writer, &remote, replace_start, replace_end);

    let remote_final = remote
        .lookup(remote_dir.ino, b"final.bin")
        .expect("lookup replaced final");
    assert_eq!(remote_final.ino, temp.ino);
    assert!(
        remote.get_attr(old.ino).is_err(),
        "old inode must be removed"
    );
    let remote_attr = remote
        .get_attr(remote_final.ino)
        .expect("get replaced attr");
    assert_eq!(remote_attr.size, block_size + 4096);
    assert_eq!(remote_attr.committed_size, block_size + 4096);
    assert_eq!(remote_attr.committed_content_epoch, 2);
    assert_eq!(remote_attr.upload_state, UploadState::Ready);
    assert_eq!(
        lookup_object_ids(&remote, remote_final.ino, remote_attr.size)
            .expect("replacement object ids"),
        vec![new_block0.object_id, new_block1.object_id]
    );
}

#[test]
fn self_ack_of_local_create_keeps_later_unlink_visible_as_absent() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack initial local state");

    let file = pg
        .create_file(ROOT_INO, b"copy-chain.0", 0, 0, 0o644)
        .expect("create local copy");
    let mut attr = pg.get_attr(file.ino).expect("load local copy attrs");
    attr.size = 1;
    attr.committed_size = 1;
    attr.content_epoch = 1;
    attr.committed_content_epoch = 1;
    attr.upload_state = UploadState::Ready;
    pg.set_attr(&attr).expect("make local copy publishable");
    let create_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("create end");
    let create_events = pg
        .local
        .read_events_range(start, create_end)
        .expect("read local create events");
    let self_create = RemoteApplyCoordinator::project_local_batch(&create_events).events;
    assert!(!self_create.is_empty(), "create prefix must be publishable");

    pg.unlink(ROOT_INO, b"copy-chain.0")
        .expect("unlink local copy");
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("unlink end");
    assert!(pg.local.lookup(ROOT_INO, b"copy-chain.0").is_err());
    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("local suffix overlay");
    assert!(
        overlay
            .dentry_keys
            .contains(&encode_dentry_key(ROOT_INO, b"copy-chain.0"))
    );

    apply_self_replay(&pg, self_create, start, end, overlay);

    assert!(
        matches!(pg.get_attr(file.ino), Err(MetaError::InodeNotFound(_))),
        "self-acknowledging the create must not restore the later unlinked inode"
    );
    pg.local_journal()
        .persist_flushed_event_seq(end)
        .expect("ack the later local unlink after base replay");
    assert!(
        matches!(
            pg.local.lookup(ROOT_INO, b"copy-chain.0"),
            Err(MetaError::EntryNotFound { .. })
        ),
        "acknowledging the earlier create and later unlink must leave the name absent"
    );
}

#[test]
fn self_ack_uses_event_bound_refreshed_in_replay_transaction() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack initial local state");

    let captured_next_event_seq = pg.local.get_counter(NEXT_EVENT_SEQ).expect("captured end");
    let file = pg
        .create_file(ROOT_INO, b"self-ack-refreshed-bound", 0, 0, 0o644)
        .expect("create local file after replay context capture");
    let mut attr = pg.get_attr(file.ino).expect("load local file attrs");
    attr.size = 1;
    attr.committed_size = 1;
    attr.content_epoch = 1;
    attr.committed_content_epoch = 1;
    attr.upload_state = UploadState::Ready;
    pg.set_attr(&attr).expect("make local file publishable");
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let local_events = pg
        .local
        .read_events_range(start, end)
        .expect("read local events");
    let self_create = RemoteApplyCoordinator::project_local_batch(&local_events).events;

    let outcome = RemoteApplyCoordinator::new(&pg.local)
        .apply_decoded_batches(
            vec![DecodedReplayBatch {
                batch_version: 1,
                events: self_create,
                is_self_batch: true,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: start,
                next_event_seq: captured_next_event_seq,
                initial_overlay: OverlayConflictSets::default(),
            },
        )
        .expect("apply self replay with stale captured bound");

    assert_eq!(
        outcome.flushed_event_seq,
        Some(end),
        "self replay must acknowledge the prefix visible in its write transaction"
    );
}

#[test]
fn self_replay_of_draft_unlink_does_not_emit_entry_invalidation() {
    use crate::coherence::InvalidationIntent;

    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack initial local state");
    let file = pg
        .create_file(ROOT_INO, b"draft-unlink-no-invalidation", 0, 0, 0o644)
        .expect("create local draft");
    let mut attr = pg.get_attr(file.ino).expect("load draft attrs");
    attr.size = 1;
    attr.committed_size = 1;
    attr.content_epoch = 1;
    attr.committed_content_epoch = 1;
    attr.upload_state = UploadState::Ready;
    pg.set_attr(&attr).expect("make draft publishable");
    let create_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("create end");
    let local_events = pg
        .local
        .read_events_range(start, create_end)
        .expect("read create events");
    let self_create = RemoteApplyCoordinator::project_local_batch(&local_events).events;

    pg.unlink(ROOT_INO, b"draft-unlink-no-invalidation")
        .expect("unlink draft before self replay");
    journaled_invalidation_intents(&pg);
    apply_self_replay(
        &pg,
        self_create,
        start,
        pg.local.get_counter(NEXT_EVENT_SEQ).expect("unlink end"),
        pg.local_journal()
            .local_overlay_conflicts()
            .expect("pending overlay"),
    );

    assert!(
        journaled_invalidation_intents(&pg)
            .iter()
            .all(|intent| !matches!(
                intent,
                InvalidationIntent::Entry { name, .. }
                    if name.as_slice() == b"draft-unlink-no-invalidation"
            )),
        "rebasing a locally deleted draft must not publish a transient entry invalidation"
    );
}

#[test]
fn self_apply_with_mismatched_local_prefix_keeps_later_unlink_absent() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack initial local state");

    let file = pg
        .create_file(ROOT_INO, b"copy-chain.mismatch", 0, 0, 0o644)
        .expect("create local copy");
    let mut attr = pg.get_attr(file.ino).expect("load local copy attrs");
    attr.size = 1;
    attr.committed_size = 1;
    attr.content_epoch = 1;
    attr.committed_content_epoch = 1;
    attr.upload_state = UploadState::Ready;
    pg.set_attr(&attr).expect("make local copy publishable");
    let create_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("create end");
    let create_events = pg
        .local
        .read_events_range(start, create_end)
        .expect("read local create events");
    let mut self_create = RemoteApplyCoordinator::project_local_batch(&create_events).events;
    assert!(!self_create.is_empty(), "create prefix must be publishable");
    let replayed_attr = self_create
        .iter_mut()
        .find_map(|event| match event {
            MetaEvent::SetAttr { attr } if attr.ino == file.ino => Some(attr),
            _ => None,
        })
        .expect("self batch has a file attribute");
    replayed_attr.mtime = replayed_attr.mtime.saturating_add(1);

    pg.unlink(ROOT_INO, b"copy-chain.mismatch")
        .expect("unlink local copy");
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("unlink end");
    assert_eq!(
        RemoteApplyCoordinator::new(&pg.local)
            .acknowledge_local_prefix_from_self_batch(&self_create, start, end)
            .expect("check mismatched self prefix"),
        None,
        "different projected attrs must not advance the local event cursor"
    );

    RemoteApplyCoordinator::new(&pg.local)
        .apply_decoded_batches(
            vec![DecodedReplayBatch {
                batch_version: 1,
                events: self_create,
                is_self_batch: true,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: start,
                next_event_seq: end,
                initial_overlay: pg
                    .local_journal()
                    .local_overlay_conflicts()
                    .expect("pending overlay"),
            },
        )
        .expect("apply mismatched self batch");

    assert!(
        matches!(
            pg.local.lookup(ROOT_INO, b"copy-chain.mismatch"),
            Err(MetaError::EntryNotFound { .. })
        ),
        "the unacknowledged local journal must mask the self-applied base dentry"
    );
}

#[test]
fn self_ack_of_local_create_preserves_later_rename_source_and_destination() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack initial local state");

    let file = pg
        .create_file(ROOT_INO, b"copy-chain.from", 0, 0, 0o644)
        .expect("create local copy");
    let mut attr = pg.get_attr(file.ino).expect("load local copy attrs");
    attr.size = 1;
    attr.committed_size = 1;
    attr.content_epoch = 1;
    attr.committed_content_epoch = 1;
    attr.upload_state = UploadState::Ready;
    pg.set_attr(&attr).expect("make local copy publishable");
    let create_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("create end");
    let create_events = pg
        .local
        .read_events_range(start, create_end)
        .expect("read local create events");
    let self_create = RemoteApplyCoordinator::project_local_batch(&create_events).events;
    assert!(!self_create.is_empty(), "create prefix must be publishable");

    pg.rename_atomic(
        ROOT_INO,
        b"copy-chain.from",
        ROOT_INO,
        b"copy-chain.last",
        true,
        false,
    )
    .expect("rename local copy");
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("rename end");
    assert!(pg.local.lookup(ROOT_INO, b"copy-chain.from").is_err());
    assert!(pg.local.lookup(ROOT_INO, b"copy-chain.last").is_ok());
    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("local suffix overlay");

    apply_self_replay(&pg, self_create, start, end, overlay);

    assert!(
        matches!(
            pg.local.lookup(ROOT_INO, b"copy-chain.from"),
            Err(MetaError::EntryNotFound { .. })
        ),
        "acknowledging the earlier create must not restore the later rename source"
    );
    assert_eq!(
        pg.local
            .lookup(ROOT_INO, b"copy-chain.last")
            .expect("renamed destination remains visible")
            .ino,
        file.ino
    );
}

#[test]
fn self_replay_of_rename_away_keeps_recreated_source_and_unlinked_destination() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack initial local state");

    let old = pg
        .create_file(ROOT_INO, b"NEWTIPS.PPT", 0, 0, 0o644)
        .expect("create local file");
    let mut attr = pg.get_attr(old.ino).expect("load local attrs");
    attr.size = 1;
    attr.committed_size = 1;
    attr.content_epoch = 1;
    attr.committed_content_epoch = 1;
    attr.upload_state = UploadState::Ready;
    pg.set_attr(&attr).expect("make local file publishable");
    pg.rename_atomic(
        ROOT_INO,
        b"NEWTIPS.PPT",
        ROOT_INO,
        b"PPTC241.TMP",
        true,
        false,
    )
    .expect("rename away locally");
    let prefix_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("prefix end");
    let prefix_events = pg
        .local
        .read_events_range(start, prefix_end)
        .expect("read published prefix");
    let published = RemoteApplyCoordinator::project_local_batch(&prefix_events).events;
    assert!(
        published
            .iter()
            .any(|event| matches!(event, MetaEvent::RenameEntry { .. })),
        "published prefix must carry the rename: {published:?}"
    );

    let recreated = pg
        .create_file(ROOT_INO, b"NEWTIPS.PPT", 0, 0, 0o644)
        .expect("recreate source name locally");
    pg.unlink(ROOT_INO, b"PPTC241.TMP")
        .expect("unlink rename destination locally");
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("suffix end");
    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("local suffix overlay");

    apply_self_replay(&pg, published, start, end, overlay);

    assert_eq!(
        pg.local
            .lookup(ROOT_INO, b"NEWTIPS.PPT")
            .expect("recreated source name must survive its own rename echo")
            .ino,
        recreated.ino
    );
    assert!(
        matches!(
            pg.local.lookup(ROOT_INO, b"PPTC241.TMP"),
            Err(MetaError::EntryNotFound { .. })
        ),
        "the echo must not resurrect a destination unlinked locally"
    );
}

#[test]
fn pending_replay_of_local_unlink_hides_echoed_rename_destination() {
    assert_local_unlink_hides_echoed_destination(false);
}

#[test]
fn pending_replay_of_open_unlink_write_and_close_hides_echoed_rename_destination() {
    assert_local_unlink_hides_echoed_destination(true);
}

fn assert_local_unlink_hides_echoed_destination(open_handle: bool) {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack initial local state");

    let file = pg
        .create_file(ROOT_INO, b"NEWTIPS.PPT", 0, 0, 0o644)
        .expect("create local file");
    let mut attr = pg.get_attr(file.ino).expect("load local attrs");
    attr.size = 1;
    attr.committed_size = 1;
    attr.content_epoch = 1;
    attr.committed_content_epoch = 1;
    attr.upload_state = UploadState::Ready;
    pg.set_attr(&attr).expect("make local file publishable");
    // Canceling this overlay retains the committed version for peers, while
    // the local journal must also retain the namespace removal.
    pg.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(77_033, 1))
        .expect("stage unpublished overlay slice");
    pg.rename_atomic(
        ROOT_INO,
        b"NEWTIPS.PPT",
        ROOT_INO,
        b"PPTC321.TMP",
        true,
        false,
    )
    .expect("rename away locally");
    let prefix_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("prefix end");
    let prefix_events = pg
        .local
        .read_events_range(start, prefix_end)
        .expect("read published prefix");
    let published = RemoteApplyCoordinator::project_local_batch(&prefix_events).events;
    assert!(
        published.iter().any(|event| matches!(
            event,
            MetaEvent::RenameEntry { new_name, .. } if new_name.as_slice() == b"PPTC321.TMP"
        )),
        "published prefix must carry the rename: {published:?}"
    );

    if open_handle {
        pg.unlink_open_handle(ROOT_INO, b"PPTC321.TMP")
            .expect("unlink open destination");
        let mut unlinked = pg.get_attr(file.ino).expect("open inode attrs");
        assert_eq!(unlinked.nlink, 0);
        unlinked.content_epoch += 1;
        unlinked.size += 1;
        pg.set_attr(&unlinked)
            .expect("write through unlinked handle");
        pg.remove_attr(file.ino).expect("last close cleanup");
    } else {
        pg.unlink(ROOT_INO, b"PPTC321.TMP")
            .expect("unlink rename destination locally");
    }
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("suffix end");
    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("local suffix overlay");
    apply_self_replay(&pg, published, start, end, overlay);

    assert!(
        matches!(
            pg.local.lookup(ROOT_INO, b"PPTC321.TMP"),
            Err(MetaError::EntryNotFound { .. })
        ),
        "self echo must preserve the local unlink"
    );

    // A replay page that reconciled serving keys re-applies the unflushed suffix.
    let suffix = pg
        .local
        .read_events_range(prefix_end, end)
        .expect("read unflushed suffix");
    assert!(
        suffix.iter().any(|event| matches!(event,
            MetaEvent::RemoveLocalEntry { parent: ROOT_INO, name } if name == b"PPTC321.TMP"
        )),
        "the journal must retain the exact locally removed name"
    );
    let projected_suffix = RemoteApplyCoordinator::project_local_batch(&suffix).events;
    assert!(
        !projected_suffix.iter().any(|event| matches!(
            event,
            MetaEvent::RemoveEntry { .. } | MetaEvent::RemoveLocalEntry { .. }
        )),
        "canceling the update must retain the published peer name"
    );
    for _ in 0..2 {
        pg.local
            .apply_replica_serving_state_for_pending_replay(&suffix)
            .expect("replay pending serving state");
    }

    assert!(
        matches!(
            pg.local.lookup(ROOT_INO, b"PPTC321.TMP"),
            Err(MetaError::EntryNotFound { .. })
        ),
        "replaying the local unlink must not expose the echoed base destination"
    );
    apply_self_replay(
        &pg,
        projected_suffix,
        prefix_end,
        end,
        pg.local_journal()
            .local_overlay_conflicts()
            .expect("suffix overlay"),
    );
    assert!(
        matches!(
            pg.local.lookup(ROOT_INO, b"PPTC321.TMP"),
            Err(MetaError::EntryNotFound { .. })
        ),
        "acknowledging rollback must keep the local name absent"
    );

    let pruned = pg
        .local
        .prune_local_event_log_before(end, 1024)
        .expect("prune acknowledged journal");
    assert!(
        pruned.rows > 0,
        "the new local event must survive pruning into authority state"
    );
    RemoteApplyCoordinator::new(&pg.local)
        .reconcile_serving_dentries_from_base_with_overlay(
            &HashSet::from([encode_dentry_key(ROOT_INO, b"PPTC321.TMP")]),
            &OverlayConflictSets::default(),
        )
        .expect("post-pull reconciliation after pruning");
    assert!(
        matches!(
            pg.local.lookup(ROOT_INO, b"PPTC321.TMP"),
            Err(MetaError::EntryNotFound { .. })
        ),
        "pruning must not release local deletion authority"
    );

    if !open_handle {
        pg.local_journal()
            .persist_flushed_event_seq(end)
            .expect("ack local journal");
        pg.local
            .get_attr(file.ino)
            .expect("rollback retains the published inode attr");
        // A peer deleting the same inode agrees with the local deletion.
        apply_decoded_foreign_batches_locked(
            &pg,
            vec![DecodedReplayBatch {
                batch_version: 2,
                events: vec![
                    MetaEvent::RemoveEntry {
                        parent: ROOT_INO,
                        name: b"PPTC321.TMP".to_vec(),
                    },
                    MetaEvent::RemoveAttr { ino: file.ino },
                ],
                is_self_batch: false,
            }],
            None,
            1,
        )
        .expect("apply peer deletion");
        assert!(
            matches!(
                pg.local.get_attr(file.ino),
                Err(MetaError::InodeNotFound(_))
            ),
            "a peer removal of a locally deleted inode must not leave its served attr"
        );
    }

    let recreated = pg
        .create_file(ROOT_INO, b"PPTC321.TMP", 0, 0, 0o644)
        .expect("exclusive recreate of the unlinked name");
    assert_ne!(recreated.ino, file.ino);
}

#[test]
fn self_replay_uses_local_namespace_events_committed_after_context_capture() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack initial local state");

    let file = pg
        .create_file(ROOT_INO, b"copy-chain.context", 0, 0, 0o644)
        .expect("create local copy");
    let mut attr = pg.get_attr(file.ino).expect("load local copy attrs");
    attr.size = 1;
    attr.committed_size = 1;
    attr.content_epoch = 1;
    attr.committed_content_epoch = 1;
    attr.upload_state = UploadState::Ready;
    pg.set_attr(&attr).expect("make local copy publishable");
    let captured_next_event_seq = pg.local.get_counter(NEXT_EVENT_SEQ).expect("create end");
    let create_events = pg
        .local
        .read_events_range(start, captured_next_event_seq)
        .expect("read local create events");
    let self_create = RemoteApplyCoordinator::project_local_batch(&create_events).events;
    assert!(!self_create.is_empty(), "create prefix must be publishable");
    let captured_overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("capture overlay");

    pg.rename_atomic(
        ROOT_INO,
        b"copy-chain.context",
        ROOT_INO,
        b"copy-chain.renamed",
        true,
        false,
    )
    .expect("rename after replay context capture");
    assert!(
        pg.local.get_counter(NEXT_EVENT_SEQ).expect("rename end") > captured_next_event_seq,
        "rename must be outside the captured event range"
    );

    apply_self_replay(
        &pg,
        self_create,
        start,
        captured_next_event_seq,
        captured_overlay,
    );

    assert!(
        matches!(
            pg.local.lookup(ROOT_INO, b"copy-chain.context"),
            Err(MetaError::EntryNotFound { .. })
        ),
        "replay must not restore the pre-rename source from a stale context"
    );
    assert_eq!(
        pg.local
            .lookup(ROOT_INO, b"copy-chain.renamed")
            .expect("renamed destination remains visible")
            .ino,
        file.ino
    );
}

#[test]
fn self_replay_rebases_later_published_rename_not_yet_replayed() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack initial local state");

    let file = pg
        .create_file(ROOT_INO, b"copy-chain.published", 0, 0, 0o644)
        .expect("create local copy");
    let mut attr = pg.get_attr(file.ino).expect("load local copy attrs");
    attr.size = 1;
    attr.committed_size = 1;
    attr.content_epoch = 1;
    attr.committed_content_epoch = 1;
    attr.upload_state = UploadState::Ready;
    pg.set_attr(&attr).expect("make local copy publishable");
    let create_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("create end");
    let create_events = pg
        .local
        .read_events_range(start, create_end)
        .expect("read local create events");
    let self_create = RemoteApplyCoordinator::project_local_batch(&create_events).events;

    pg.rename_atomic(
        ROOT_INO,
        b"copy-chain.published",
        ROOT_INO,
        b"copy-chain.next",
        true,
        false,
    )
    .expect("rename local copy");
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("rename end");
    // The rename is published at a later PG version whose self batch has not replayed.
    let rename_range = LocalEventRange {
        start: create_end,
        end,
    };
    pg.local_journal()
        .mark_local_event_ranges_published_with_prefix(
            &[rename_range],
            Some((2, vec![rename_range])),
        )
        .expect("record published rename");
    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("local suffix overlay");

    let progress = pg
        .local_journal()
        .unprocessed_local_event_progress()
        .expect("progress");
    RemoteApplyCoordinator::new(&pg.local)
        .with_local_event_overlay_exclusions(
            pg.local_journal()
                .local_event_overlay_exclusions()
                .expect("exclusions"),
        )
        .with_published_prefixes(progress.published_prefixes)
        .apply_decoded_batches(
            vec![DecodedReplayBatch {
                batch_version: 1,
                events: self_create,
                is_self_batch: true,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: start,
                next_event_seq: end,
                initial_overlay: overlay,
            },
        )
        .expect("apply self create");

    assert!(
        matches!(
            pg.local.lookup(ROOT_INO, b"copy-chain.published"),
            Err(MetaError::EntryNotFound { .. })
        ),
        "an unreplayed published rename must keep its source absent"
    );
    assert_eq!(
        pg.local
            .lookup(ROOT_INO, b"copy-chain.next")
            .expect("published rename destination remains visible")
            .ino,
        file.ino
    );
}

#[test]
fn self_replay_of_published_directory_rename_preserves_local_only_replacement() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let directory = pg
        .local
        .create_dir(ROOT_INO, b"X.457", 0, 0, 0o755)
        .expect("create setup directory");
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("acknowledge setup");

    let rename_start = setup_end;
    pg.local
        .rename_atomic(ROOT_INO, b"X.457", ROOT_INO, b"X.315", false, false)
        .expect("rename setup directory");
    let rename_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("rename end");
    let prefix_range = LocalEventRange {
        start: rename_start,
        end: rename_end,
    };
    let prefix_events = pg
        .local
        .read_events_range(rename_start, rename_end)
        .expect("read rename prefix");
    let prefix = RemoteApplyCoordinator::project_local_batch(&prefix_events).events;
    pg.local_journal()
        .mark_local_event_ranges_published_with_prefix(
            &[prefix_range],
            Some((1, vec![prefix_range])),
        )
        .expect("record published rename prefix");

    let draft_start = rename_end;
    let draft = pg
        .local
        .create_file(ROOT_INO, b"X.457", 0, 0, 0o644)
        .expect("create local-only replacement draft");
    let draft_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("draft end");
    let draft_events = pg
        .local
        .read_events_range(draft_start, draft_end)
        .expect("read draft suffix");
    assert!(
        RemoteApplyCoordinator::project_local_batch(&draft_events)
            .events
            .is_empty(),
        "the replacement has no PG batch to restore its name"
    );
    pg.local_journal()
        .complete_local_event_ranges(&[LocalEventRange {
            start: draft_start,
            end: draft_end,
        }])
        .expect("complete local-only draft suffix");
    assert_eq!(
        pg.flushed_event_seq.load(Ordering::SeqCst),
        setup_end,
        "the older unpublished-to-base prefix must pin the local cursor"
    );

    pg.local_journal()
        .apply_replay_page_atomically(
            vec![DecodedReplayBatch {
                batch_version: 1,
                events: prefix,
                is_self_batch: true,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: setup_end,
                next_event_seq: draft_end,
                initial_overlay: pg
                    .local_journal()
                    .local_overlay_conflicts()
                    .expect("local overlay"),
            },
        )
        .expect("replay published rename through production page wrapper");

    assert_eq!(
        pg.local
            .lookup(ROOT_INO, b"X.457")
            .expect("draft stays at original name")
            .ino,
        draft.ino
    );
    assert_eq!(
        pg.local
            .lookup(ROOT_INO, b"X.315")
            .expect("renamed directory remains")
            .ino,
        directory.ino
    );
    assert!(
        pg.local_journal()
            .unprocessed_local_event_progress()
            .expect("completed replay progress")
            .local_only_completed
            .is_empty(),
        "acknowledged local-only markers must be retired with the cursor"
    );
}

#[test]
fn self_replay_keeps_local_only_replacement_over_later_unreplayed_rename() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let directory = pg
        .local
        .create_dir(ROOT_INO, b"X.457", 0, 0, 0o755)
        .expect("create setup directory");
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("acknowledge setup");

    let first_start = setup_end;
    pg.local
        .create_dir(ROOT_INO, b"other", 0, 0, 0o755)
        .expect("create first published directory");
    let first_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("first end");
    let first_range = LocalEventRange {
        start: first_start,
        end: first_end,
    };
    let first_events = pg
        .local
        .read_events_range(first_start, first_end)
        .expect("read first prefix");
    let first = RemoteApplyCoordinator::project_local_batch(&first_events).events;
    pg.local_journal()
        .mark_local_event_ranges_published_with_prefix(&[first_range], Some((1, vec![first_range])))
        .expect("record first published prefix");

    let rename_start = first_end;
    pg.local
        .rename_atomic(ROOT_INO, b"X.457", ROOT_INO, b"X.315", false, false)
        .expect("rename setup directory");
    let rename_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("rename end");
    let rename_range = LocalEventRange {
        start: rename_start,
        end: rename_end,
    };
    pg.local_journal()
        .mark_local_event_ranges_published_with_prefix(
            &[rename_range],
            Some((2, vec![rename_range])),
        )
        .expect("record later published rename prefix");

    let draft_start = rename_end;
    let draft = pg
        .local
        .create_file(ROOT_INO, b"X.457", 0, 0, 0o644)
        .expect("create local-only replacement draft");
    let draft_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("draft end");
    pg.local_journal()
        .complete_local_event_ranges(&[LocalEventRange {
            start: draft_start,
            end: draft_end,
        }])
        .expect("complete local-only draft suffix");

    pg.local_journal()
        .apply_replay_page_atomically(
            vec![DecodedReplayBatch {
                batch_version: 1,
                events: first,
                is_self_batch: true,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: setup_end,
                next_event_seq: draft_end,
                initial_overlay: pg
                    .local_journal()
                    .local_overlay_conflicts()
                    .expect("local overlay"),
            },
        )
        .expect("replay first published prefix");

    assert_eq!(
        pg.local
            .lookup(ROOT_INO, b"X.457")
            .expect("newer draft outranks the older unreplayed rename source")
            .ino,
        draft.ino
    );
    assert_eq!(
        pg.local
            .lookup(ROOT_INO, b"X.315")
            .expect("renamed directory remains")
            .ino,
        directory.ino
    );
}

/// A local-only draft name wins over a foreign create of the same name
/// whether or not the foreign batch shares its replay page with a self batch.
fn foreign_create_over_local_only_draft(with_self_batch: bool) -> (Ino, Ino) {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack setup");

    pg.local
        .create_dir(ROOT_INO, b"other", 0, 0, 0o755)
        .expect("create published directory");
    let published_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("published end");
    let published_range = LocalEventRange {
        start,
        end: published_end,
    };
    let published_events = pg
        .local
        .read_events_range(start, published_end)
        .expect("read published prefix");
    let published = RemoteApplyCoordinator::project_local_batch(&published_events).events;
    pg.local_journal()
        .mark_local_event_ranges_published_with_prefix(
            &[published_range],
            Some((2, vec![published_range])),
        )
        .expect("record published prefix that pins the cursor");

    let draft = pg
        .local
        .create_file(ROOT_INO, b"draft", 0, 0, 0o644)
        .expect("create local-only draft");
    let draft_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("draft end");
    pg.local_journal()
        .complete_local_event_ranges(&[LocalEventRange {
            start: published_end,
            end: draft_end,
        }])
        .expect("complete local-only draft");

    let remote_ino = ROOT_INO + 9_101;
    let mut batches = vec![DecodedReplayBatch {
        batch_version: 1,
        events: vec![
            MetaEvent::SetAttr {
                attr: InodeAttr::new_dir(remote_ino, ROOT_INO, 0, 0, 0o755),
            },
            MetaEvent::AddEntry {
                parent: ROOT_INO,
                name: b"draft".to_vec(),
                entry: DirEntryValue {
                    ino: remote_ino,
                    kind: FileType::Directory,
                },
            },
        ],
        is_self_batch: false,
    }];
    if with_self_batch {
        batches.push(DecodedReplayBatch {
            batch_version: 2,
            events: published,
            is_self_batch: true,
        });
    }
    pg.local_journal()
        .apply_replay_page_atomically(
            batches,
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq: start,
                next_event_seq: draft_end,
                initial_overlay: pg
                    .local_journal()
                    .local_overlay_conflicts()
                    .expect("local overlay"),
            },
        )
        .expect("replay page");
    let served = pg
        .local
        .lookup(ROOT_INO, b"draft")
        .expect("draft name stays served")
        .ino;
    (served, draft.ino)
}

#[test]
fn local_only_draft_wins_over_foreign_create_alone_in_page() {
    let (served, draft) = foreign_create_over_local_only_draft(false);
    assert_eq!(served, draft);
}

#[test]
fn local_only_draft_wins_over_foreign_create_next_to_self_batch() {
    let (served, draft) = foreign_create_over_local_only_draft(true);
    assert_eq!(served, draft);
}

#[test]
fn pending_inode_removal_keeps_name_rebound_by_excluded_rename() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack initial local state");

    let old = create_published_small_file(&pg, ROOT_INO, b"linked.k", 77_301);
    pg.link(old.ino, ROOT_INO, b"linked.k2")
        .expect("add second link");
    let link_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("link end");
    let link_events = pg
        .local
        .read_events_range(start, link_end)
        .expect("read link events");
    let self_links = RemoteApplyCoordinator::project_local_batch(&link_events).events;
    apply_self_replay(
        &pg,
        self_links,
        start,
        link_end,
        OverlayConflictSets::default(),
    );

    // Replace one link; this range is treated as already published and replayed.
    let replacement = create_published_small_file(&pg, ROOT_INO, b"linked.tmp", 77_302);
    pg.rename_atomic(ROOT_INO, b"linked.tmp", ROOT_INO, b"linked.k", true, false)
        .expect("rename replacement over first link");
    let unlink_start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("unlink start");
    pg.unlink(ROOT_INO, b"linked.k2")
        .expect("unlink last old link");
    let unlink_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("unlink end");
    let pending = pg
        .local
        .read_events_range(unlink_start, unlink_end)
        .expect("read pending unlink");
    assert!(
        pending
            .iter()
            .any(|event| matches!(event, MetaEvent::RemoveAttr { ino } if *ino == old.ino)),
        "unlinking the last link must remove the old inode"
    );

    let txn = pg.local.begin_write_txn().expect("begin txn");
    let state = RedbMetaEngine::pending_local_namespace_bindings_in_txn(&txn, &pending)
        .expect("reduce pending namespace");
    let _ = txn.abort();

    assert_eq!(
        state
            .bindings
            .get(&encode_dentry_key(ROOT_INO, b"linked.k")),
        None,
        "a stale base alias must not clear the live replacement"
    );
    assert_eq!(
        pg.local
            .lookup(ROOT_INO, b"linked.k")
            .expect("replacement")
            .ino,
        replacement.ino
    );
}

#[test]
fn local_completion_does_not_advance_past_unapplied_published_prefix() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack initial local state");
    for name in [
        b"completed-prefix-a".as_slice(),
        b"completed-prefix-b".as_slice(),
        b"completed-prefix-c".as_slice(),
    ] {
        pg.create_dir(ROOT_INO, name, 0, 0, 0o755)
            .expect("create directory event range");
    }
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let completed_range = LocalEventRange { start, end };
    let published_range = LocalEventRange {
        start: start + 2,
        end: end - 2,
    };
    pg.local_journal()
        .mark_local_event_ranges_published_with_prefix(
            &[published_range],
            Some((1, vec![published_range])),
        )
        .expect("record published but unapplied prefix");
    // Completion spans local-only events around a published interior range.
    pg.local_journal()
        .complete_local_event_ranges(&[completed_range])
        .expect("complete local-only work");
    assert_eq!(
        pg.local_journal()
            .unprocessed_local_event_progress()
            .expect("local-only completion progress")
            .local_only_completed,
        vec![LocalEventRange {
            start: published_range.end,
            end,
        }],
        "published intervals and the acknowledged local-only prefix are not retained"
    );

    assert_eq!(
        pg.flushed_event_seq.load(Ordering::SeqCst),
        published_range.start,
        "cursor may advance through the local-only prefix, then must stop at the publication"
    );
    assert_eq!(
        pg.local_journal()
            .flushed_event_seq_after_completed_ranges_locked(
                pg.flushed_event_seq.load(Ordering::SeqCst),
                0,
            )
            .expect("cursor before published batch applies"),
        published_range.start,
        "the unapplied published interval must remain a barrier"
    );
    assert_eq!(
        pg.local_journal()
            .flushed_event_seq_after_completed_ranges_locked(
                pg.flushed_event_seq.load(Ordering::SeqCst),
                1,
            )
            .expect("cursor after published batch applies"),
        end,
        "the interior interval may advance once its PG version applies"
    );
}

#[test]
fn local_only_unlink_does_not_ack_unapplied_published_prefix() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack initial local state");
    let file = pg
        .create_file(ROOT_INO, b"published-then-canceled", 0, 0, 0o644)
        .expect("create local file");
    let mut attr = pg.get_attr(file.ino).expect("load file attrs");
    attr.size = 1;
    attr.committed_size = 1;
    attr.content_epoch = 1;
    attr.committed_content_epoch = 1;
    attr.upload_state = UploadState::Ready;
    pg.set_attr(&attr).expect("make file publishable");
    let published_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("published end");
    let published_range = LocalEventRange {
        start,
        end: published_end,
    };
    pg.local_journal()
        .mark_local_event_ranges_published_with_prefix(
            &[published_range],
            Some((1, vec![published_range])),
        )
        .expect("record published but unapplied prefix");

    // This models a canceled pending window after publication, before its self page applies.
    {
        let mut state = pg.pending_state.lock().expect("pending state");
        state.ops = 0;
        state.event_start = Some(start);
        state.event_end = published_end;
    }
    attr.size = 0;
    attr.committed_size = 0;
    attr.content_epoch = 0;
    attr.committed_content_epoch = 0;
    attr.upload_state = UploadState::Ready;
    pg.local
        .set_attr(&attr)
        .expect("stage empty draft before local-only unlink");
    pg.unlink(ROOT_INO, b"published-then-canceled")
        .expect("unlink unpublished empty draft");

    assert_eq!(
        pg.flushed_event_seq.load(Ordering::SeqCst),
        start,
        "local-only unlink must not ack an earlier published prefix before self replay"
    );
}

#[test]
fn self_ack_of_local_create_preserves_later_recreated_name() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack initial local state");

    let original = pg
        .create_file(ROOT_INO, b"copy-chain.recreated", 0, 0, 0o644)
        .expect("create original local copy");
    let mut original_attr = pg.get_attr(original.ino).expect("load original attrs");
    original_attr.size = 1;
    original_attr.committed_size = 1;
    original_attr.content_epoch = 1;
    original_attr.committed_content_epoch = 1;
    original_attr.upload_state = UploadState::Ready;
    pg.set_attr(&original_attr)
        .expect("make original publishable");
    let create_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("create end");
    let create_events = pg
        .local
        .read_events_range(start, create_end)
        .expect("read original create events");
    let self_create = RemoteApplyCoordinator::project_local_batch(&create_events).events;
    assert!(!self_create.is_empty(), "create prefix must be publishable");

    pg.unlink(ROOT_INO, b"copy-chain.recreated")
        .expect("unlink original local copy");
    let replacement = pg
        .create_file(ROOT_INO, b"copy-chain.recreated", 0, 0, 0o644)
        .expect("recreate local copy");
    let mut replacement_attr = pg
        .get_attr(replacement.ino)
        .expect("load replacement attrs");
    replacement_attr.size = 1;
    replacement_attr.committed_size = 1;
    replacement_attr.content_epoch = 1;
    replacement_attr.committed_content_epoch = 1;
    replacement_attr.upload_state = UploadState::Ready;
    pg.set_attr(&replacement_attr)
        .expect("make replacement publishable");
    let end = pg
        .local
        .get_counter(NEXT_EVENT_SEQ)
        .expect("replacement end");
    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("local suffix overlay");

    apply_self_replay(&pg, self_create, start, end, overlay);

    assert_eq!(
        pg.local
            .lookup(ROOT_INO, b"copy-chain.recreated")
            .expect("recreated name remains visible")
            .ino,
        replacement.ino,
        "the suffix's final create must win over the acknowledged earlier create"
    );
}

#[test]
fn self_replay_of_unlinked_empty_draft_keeps_remaining_hardlink() {
    // xfstests generic/089 lock dance: create an empty file, hard-link the
    // lock name to it, then unlink the original name.
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack initial local state");

    let draft = pg
        .create_file(ROOT_INO, b"t_mtab~1234", 0, 0, 0o600)
        .expect("create empty draft");
    pg.link(draft.ino, ROOT_INO, b"t_mtab~")
        .expect("link lock name");
    let unlinked = pg
        .unlink(ROOT_INO, b"t_mtab~1234")
        .expect("unlink original name");
    assert_eq!(
        unlinked.nlink, 1,
        "the lock name still references the inode"
    );

    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let events = pg.local.read_events_range(start, end).expect("read events");
    let projected = RemoteApplyCoordinator::project_local_batch(&events);
    assert!(
        !projected.events.iter().any(|event| matches!(
            event,
            MetaEvent::RemoveAttr { ino } | MetaEvent::RemoveRegularFileGraph { ino }
                if *ino == draft.ino
        )),
        "unlinking one of two names must not publish inode removal: {:?}",
        projected.events
    );
    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("local suffix overlay");

    apply_self_replay(&pg, projected.events, start, end, overlay);

    let lock = pg
        .local
        .lookup(ROOT_INO, b"t_mtab~")
        .expect("lock name survives self replay");
    assert_eq!(lock.ino, draft.ino);
    assert_eq!(pg.get_attr(draft.ino).expect("inode survives").nlink, 1);
}

fn apply_self_replay(
    pg: &PgMetaEngine,
    events: Vec<MetaEvent>,
    flushed_event_seq: u64,
    next_event_seq: u64,
    initial_overlay: OverlayConflictSets,
) {
    RemoteApplyCoordinator::new(&pg.local)
        .apply_decoded_batches(
            vec![DecodedReplayBatch {
                batch_version: 1,
                events,
                is_self_batch: true,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 0,
                current_namespace_version: 0,
                flushed_event_seq,
                next_event_seq,
                initial_overlay,
            },
        )
        .expect("apply self replay");
}

#[test]
fn self_replay_of_replaced_file_does_not_journal_unchanged_serving_state() {
    // Delete an uploaded file, write a same-named replacement, then see both
    // acknowledged back: the serving view already holds exactly that state.
    let (_dir, pg) = temp_pg_engine_for_unit();
    create_published_small_file(&pg, ROOT_INO, b"replaced.dat", 77_201);
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack setup");

    pg.unlink(ROOT_INO, b"replaced.dat").expect("unlink old");
    create_published_small_file(&pg, ROOT_INO, b"replaced.dat", 77_202);
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let events = pg.local.read_events_range(start, end).expect("read events");
    let projected = RemoteApplyCoordinator::project_local_batch(&events);
    let initial_overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay");
    journaled_invalidation_intents(&pg);

    apply_self_replay(&pg, projected.events, start, end, initial_overlay);

    let intents = journaled_invalidation_intents(&pg);
    assert!(
        intents.is_empty(),
        "an acknowledged self replacement must not invalidate the mount's own cache: {intents:?}"
    );
}

#[test]
fn self_replay_still_journals_when_serving_dentry_diverged_from_base() {
    use crate::coherence::InvalidationIntent;

    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.flushed_event_seq.load(Ordering::SeqCst);
    let entry = pg
        .create_dir(ROOT_INO, b"diverged-dir", 0, 0, 0o755)
        .expect("create local dir");
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let events = pg.local.read_events_range(start, end).expect("read events");
    let projected = RemoteApplyCoordinator::project_local_batch(&events);
    pg.local
        .apply_replica_serving_state(&[MetaEvent::AddEntry {
            parent: ROOT_INO,
            name: b"diverged-dir".to_vec(),
            entry: DirEntryValue {
                ino: ROOT_INO,
                kind: FileType::Directory,
            },
        }])
        .expect("simulate stale serving dentry before self replay");
    let initial_overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay");
    journaled_invalidation_intents(&pg);

    apply_self_replay(&pg, projected.events, start, end, initial_overlay);

    assert_eq!(
        pg.lookup(ROOT_INO, b"diverged-dir").expect("lookup").ino,
        entry.ino
    );
    let intents = journaled_invalidation_intents(&pg);
    assert!(
        intents.iter().any(|intent| matches!(
            intent,
            InvalidationIntent::Entry { parent, name, .. }
                if *parent == ROOT_INO && name.as_slice() == b"diverged-dir"
        )),
        "a real serving correction must still be announced: {intents:?}"
    );
}

#[test]
fn restoring_pending_local_state_does_not_journal_the_mounts_own_writes() {
    // A new file written through this mount: the pending suffix of the local event
    // log is replayed into serving after every flush and acknowledgement. The
    // serving view already holds those events, and the kernel saw them directly.
    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = pg
        .create_file(ROOT_INO, b"written-locally.dat", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&pg, file.ino, 3 * 64, 1);
    for (index, object_id) in [77_501u64, 77_502, 77_503].into_iter().enumerate() {
        pg.stage_payload_slice(
            file.ino,
            index as u32,
            &PayloadRef::new_partial(object_id, 64),
        )
        .expect("stage block");
    }
    journaled_invalidation_intents(&pg);

    pg.local_journal()
        .restore_pending_state_from_local_log()
        .expect("restore pending state");

    let intents = journaled_invalidation_intents(&pg);
    assert!(
        intents.is_empty(),
        "replaying the mount's own pending events must not invalidate its cache: {intents:?}"
    );
}

#[test]
fn restoring_pending_local_state_still_journals_a_real_serving_correction() {
    use crate::coherence::InvalidationIntent;

    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = pg
        .create_file(ROOT_INO, b"corrected.dat", 0, 0, 0o644)
        .expect("create file");
    set_file_state(&pg, file.ino, 64, 1);
    // Serving lost the local size, e.g. a foreign apply rewrote the inode.
    let mut stale = pg.get_attr(file.ino).expect("attr");
    stale.size = 0;
    pg.local
        .apply_replica_serving_state(&[MetaEvent::SetAttr { attr: stale }])
        .expect("regress serving attr");
    journaled_invalidation_intents(&pg);

    pg.local_journal()
        .restore_pending_state_from_local_log()
        .expect("restore pending state");

    assert_eq!(pg.get_attr(file.ino).expect("attr").size, 64);
    let intents = journaled_invalidation_intents(&pg);
    assert!(
        intents.contains(&InvalidationIntent::Attributes { ino: file.ino }),
        "restoring newer local state must still be announced: {intents:?}"
    );
}

fn foreign_page(batch_version: i64, events: Vec<MetaEvent>) -> Vec<DecodedReplayBatch> {
    vec![DecodedReplayBatch {
        batch_version,
        events,
        is_self_batch: false,
    }]
}

fn replay_foreign_page(pg: &PgMetaEngine, batch_version: i64, events: Vec<MetaEvent>) {
    let next_event_seq = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    pg.local_journal()
        .apply_replay_page_atomically(
            foreign_page(batch_version, events),
            None,
            RemoteReplayApplyContext {
                last_seq: batch_version - 1,
                current_namespace_version: batch_version - 1,
                flushed_event_seq: next_event_seq,
                next_event_seq,
                initial_overlay: OverlayConflictSets::default(),
            },
        )
        .unwrap();
}

fn create_dir_events(ino: Ino, parent: Ino, name: &[u8]) -> Vec<MetaEvent> {
    vec![
        MetaEvent::SetAttr {
            attr: InodeAttr::new_dir(ino, parent, 0, 0, 0o755),
        },
        MetaEvent::AddEntry {
            parent,
            name: name.to_vec(),
            entry: DirEntryValue {
                ino,
                kind: FileType::Directory,
            },
        },
    ]
}

/// A published (serving-ready) file, as a peer emits it after its upload commits.
fn create_file_events(ino: Ino, parent: Ino, name: &[u8]) -> Vec<MetaEvent> {
    let mut attr = InodeAttr::new_file(ino, parent, 0, 0, 0o644);
    attr.content_epoch = 1;
    attr.committed_content_epoch = 1;
    vec![
        MetaEvent::SetAttr { attr },
        MetaEvent::AddEntry {
            parent,
            name: name.to_vec(),
            entry: DirEntryValue {
                ino,
                kind: FileType::RegularFile,
            },
        },
    ]
}

/// Two peers created `shared/` during a sync window and both published. Every
/// observer replays the same global order and must keep both subtrees.
#[test]
fn replay_merges_concurrently_created_directories() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let (peer_a_dir, peer_b_dir) = (ROOT_INO + 9_100, ROOT_INO + 9_200);
    let mut peer_a = create_dir_events(peer_a_dir, ROOT_INO, b"shared");
    peer_a.extend(create_file_events(
        ROOT_INO + 9_101,
        peer_a_dir,
        b"from-a.txt",
    ));
    let mut peer_b = create_dir_events(peer_b_dir, ROOT_INO, b"shared");
    peer_b.extend(create_file_events(
        ROOT_INO + 9_201,
        peer_b_dir,
        b"from-b.txt",
    ));
    replay_foreign_page(&pg, 1, peer_a);
    replay_foreign_page(&pg, 2, peer_b);

    let shared = pg
        .local
        .lookup(ROOT_INO, b"shared")
        .expect("merged directory");
    assert_eq!(shared.kind, FileType::Directory);
    for name in [&b"from-a.txt"[..], b"from-b.txt"] {
        assert!(
            pg.local.lookup(shared.ino, name).is_ok(),
            "{} must survive the directory merge",
            String::from_utf8_lossy(name)
        );
    }
}

/// The peer whose directory became an alias keeps publishing under its own
/// inode until it replays the merge; those later events land in the merge.
#[test]
fn replay_redirects_later_events_under_a_merged_directory() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let (canonical, alias) = (ROOT_INO + 9_300, ROOT_INO + 9_400);
    replay_foreign_page(&pg, 1, create_dir_events(canonical, ROOT_INO, b"shared"));
    replay_foreign_page(&pg, 2, create_dir_events(alias, ROOT_INO, b"shared"));
    let mut later = create_file_events(ROOT_INO + 9_401, alias, b"later.txt");
    later.extend(create_dir_events(ROOT_INO + 9_402, alias, b"nested"));
    later.extend(create_file_events(
        ROOT_INO + 9_403,
        ROOT_INO + 9_402,
        b"deep.txt",
    ));
    replay_foreign_page(&pg, 3, later);

    assert_eq!(pg.local.lookup(ROOT_INO, b"shared").unwrap().ino, canonical);
    assert_eq!(
        pg.local.lookup(canonical, b"later.txt").unwrap().ino,
        ROOT_INO + 9_401
    );
    let nested = pg.local.lookup(canonical, b"nested").unwrap();
    assert!(pg.local.lookup(nested.ino, b"deep.txt").is_ok());
    assert_eq!(
        pg.local.get_attr(ROOT_INO + 9_401).unwrap().parent,
        canonical,
        "children adopt the merged directory as parent"
    );
}

#[test]
fn replay_rename_resolves_displaced_file_parent_under_merged_directory() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let (canonical, alias) = (ROOT_INO + 9_300, ROOT_INO + 9_400);
    let (displaced, moved) = (ROOT_INO + 9_401, ROOT_INO + 9_402);
    replay_foreign_page(&pg, 1, create_dir_events(canonical, ROOT_INO, b"shared"));
    replay_foreign_page(&pg, 2, create_dir_events(alias, ROOT_INO, b"shared"));

    let mut files = create_file_events(displaced, alias, b"retained.txt");
    let MetaEvent::SetAttr { attr } = &mut files[0] else {
        unreachable!("file create starts with its attributes");
    };
    attr.nlink = 2;
    let mut displaced_attr = attr.clone();
    displaced_attr.nlink = 1;
    files.push(MetaEvent::AddEntry {
        parent: alias,
        name: b"target.txt".to_vec(),
        entry: DirEntryValue {
            ino: displaced,
            kind: FileType::RegularFile,
        },
    });
    files.extend(create_file_events(moved, alias, b"source.txt"));
    replay_foreign_page(&pg, 3, files);
    replay_foreign_page(
        &pg,
        4,
        vec![MetaEvent::RenameEntry {
            parent: alias,
            name: b"source.txt".to_vec(),
            new_parent: alias,
            new_name: b"target.txt".to_vec(),
            entry: DirEntryValue {
                ino: moved,
                kind: FileType::RegularFile,
            },
            displaced_set_attr: Box::new(Some(displaced_attr)),
            displaced_remove_attr_ino: None,
            moved_dir_attr: Box::new(None),
            old_parent_attr: Box::new(None),
            new_parent_attr: Box::new(None),
        }],
    );

    assert_eq!(pg.lookup(canonical, b"target.txt").unwrap().ino, moved);
    assert_eq!(
        pg.lookup(canonical, b"retained.txt").unwrap().ino,
        displaced
    );
    let attr = pg.get_attr(displaced).unwrap();
    assert_eq!(attr.nlink, 1);
    assert_eq!(
        attr.parent, canonical,
        "rename must preserve the merged parent"
    );
}

/// A peer that removes its own empty alias must not delete the merged
/// directory that now owns the name.
#[test]
fn replay_rmdir_of_alias_keeps_merged_directory() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let (canonical, alias) = (ROOT_INO + 9_500, ROOT_INO + 9_600);
    let mut peer_a = create_dir_events(canonical, ROOT_INO, b"shared");
    peer_a.extend(create_file_events(ROOT_INO + 9_501, canonical, b"keep.txt"));
    replay_foreign_page(&pg, 1, peer_a);
    replay_foreign_page(&pg, 2, create_dir_events(alias, ROOT_INO, b"shared"));
    // Event order emitted by `rmdir`: parent attrs, RemoveAttr, RemoveEntry.
    replay_foreign_page(
        &pg,
        3,
        vec![
            MetaEvent::SetAttr {
                attr: InodeAttr::new_dir(ROOT_INO, 0, 0, 0, 0o755),
            },
            MetaEvent::RemoveAttr { ino: alias },
            MetaEvent::RemoveEntry {
                parent: ROOT_INO,
                name: b"shared".to_vec(),
            },
        ],
    );

    assert_eq!(pg.local.lookup(ROOT_INO, b"shared").unwrap().ino, canonical);
    assert!(pg.local.lookup(canonical, b"keep.txt").is_ok());
}

/// The lagging peer's own view: it created `shared/` locally, a peer published
/// `shared/` first, then its own batch replays. It must self-acknowledge its
/// journal and see both subtrees under the merged directory.
#[test]
fn self_replay_of_merged_directory_acknowledges_and_keeps_local_subtree() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let event_start = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let alias = pg
        .local
        .create_dir(ROOT_INO, b"shared", 0, 0, 0o755)
        .expect("local mkdir before seeing the peer");
    pg.local
        .create_dir(alias.ino, b"from-b", 0, 0, 0o755)
        .expect("local child under the soon-merged directory");
    let self_end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let self_events = pg.local.read_events_range(event_start, self_end).unwrap();
    let self_batch = RemoteApplyCoordinator::project_local_batch(&self_events).events;

    let canonical = ROOT_INO + 9_700;
    let mut peer_a = create_dir_events(canonical, ROOT_INO, b"shared");
    peer_a.extend(create_dir_events(ROOT_INO + 9_701, canonical, b"from-a"));
    let context = |last_seq: i64, pg: &PgMetaEngine| RemoteReplayApplyContext {
        last_seq,
        current_namespace_version: last_seq,
        flushed_event_seq: pg.flushed_event_seq.load(Ordering::SeqCst),
        next_event_seq: self_end,
        initial_overlay: pg.local_journal().local_overlay_conflicts().unwrap(),
    };
    pg.local_journal()
        .apply_replay_page_atomically(foreign_page(1, peer_a), None, context(0, &pg))
        .unwrap();
    assert_eq!(
        pg.lookup(ROOT_INO, b"shared").unwrap().ino,
        alias.ino,
        "unpublished local authority keeps serving its own directory"
    );
    pg.local_journal()
        .mark_local_event_ranges_published(&[LocalEventRange {
            start: event_start,
            end: self_end,
        }])
        .unwrap();

    let outcome = pg
        .local_journal()
        .apply_replay_page_atomically(
            vec![DecodedReplayBatch {
                batch_version: 2,
                events: self_batch,
                is_self_batch: true,
            }],
            None,
            context(1, &pg),
        )
        .unwrap();

    assert_eq!(
        outcome.flushed_event_seq,
        Some(self_end),
        "raw journal still acknowledges"
    );
    assert_eq!(pg.lookup(ROOT_INO, b"shared").unwrap().ino, canonical);
    assert!(pg.lookup(canonical, b"from-a").is_ok());
    assert!(
        pg.lookup(canonical, b"from-b").is_ok(),
        "the lagging peer's own subtree must survive the merge"
    );
}

/// A client bootstrapped from a checkpoint cut after a merge must still
/// redirect the lagging peer's later events into the merged directory.
#[test]
fn checkpoint_carries_directory_aliases_to_cold_clients() {
    let (_source_dir, source) = temp_pg_engine_for_unit();
    let (canonical, alias) = (ROOT_INO + 9_800, ROOT_INO + 9_900);
    replay_foreign_page(
        &source,
        1,
        create_dir_events(canonical, ROOT_INO, b"shared"),
    );
    replay_foreign_page(&source, 2, create_dir_events(alias, ROOT_INO, b"shared"));
    let checkpoint = source.local.export_serving_checkpoint_bytes().unwrap();

    let (_cold_dir, cold) = temp_pg_engine_for_unit();
    cold.local
        .import_serving_checkpoint_bytes(&checkpoint)
        .unwrap();
    replay_foreign_page(
        &cold,
        3,
        create_file_events(ROOT_INO + 9_901, alias, b"after-cut.txt"),
    );

    assert_eq!(
        cold.local.lookup(ROOT_INO, b"shared").unwrap().ino,
        canonical
    );
    assert!(
        cold.local.lookup(canonical, b"after-cut.txt").is_ok(),
        "the cold client must apply the alias it imported"
    );
}

/// Two peers created the same file name during a sync window. Every client
/// keeps the file whose create replays last (last writer wins).
#[test]
fn replay_resolves_concurrent_file_creates_by_last_writer() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let (first, last) = (ROOT_INO + 10_100, ROOT_INO + 10_200);
    replay_foreign_page(&pg, 1, create_file_events(first, ROOT_INO, b"same.txt"));
    replay_foreign_page(&pg, 2, create_file_events(last, ROOT_INO, b"same.txt"));

    assert_eq!(pg.local.lookup(ROOT_INO, b"same.txt").unwrap().ino, last);
    let names = pg.local.readdir(ROOT_INO).unwrap();
    assert_eq!(
        names
            .iter()
            .filter(|entry| entry.name == b"same.txt")
            .count(),
        1,
        "the name binds exactly one file"
    );
}

/// A directory never merges with a file: the later create keeps the name, as
/// for any other overwrite.
#[test]
fn replay_does_not_merge_a_directory_into_a_file() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let (file, dir) = (ROOT_INO + 10_300, ROOT_INO + 10_400);
    replay_foreign_page(&pg, 1, create_file_events(file, ROOT_INO, b"mixed"));
    replay_foreign_page(&pg, 2, create_dir_events(dir, ROOT_INO, b"mixed"));

    assert_eq!(pg.local.lookup(ROOT_INO, b"mixed").unwrap().ino, dir);
}

fn deferred_create_dir(ino: Ino, parent: Ino, name: &[u8]) -> crate::engine::NamespaceMutation {
    crate::engine::NamespaceMutation::CreateDir {
        ino,
        parent,
        name: name.to_vec(),
        uid: 0,
        gid: 0,
        mode: 0o755,
    }
}

/// A deferred mkdir admitted before a peer's `shared/` replayed commits over
/// it locally, then merges with it when its own batch replays.
#[test]
fn deferred_create_shadows_replayed_directory_and_merges_on_self_replay() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let canonical = ROOT_INO + 11_000;
    let mut peer_a = create_dir_events(canonical, ROOT_INO, b"shared");
    peer_a.extend(create_dir_events(ROOT_INO + 11_001, canonical, b"from-a"));
    replay_foreign_page(&pg, 1, peer_a);

    let event_start = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let (local, child) = (ROOT_INO + 11_100, ROOT_INO + 11_101);
    pg.local
        .apply_namespace_mutations(&[
            deferred_create_dir(local, ROOT_INO, b"shared"),
            deferred_create_dir(child, local, b"from-b"),
        ])
        .expect("a create admitted before the peer's entry replayed must commit");
    assert_eq!(pg.lookup(ROOT_INO, b"shared").unwrap().ino, local);

    let self_end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let self_events = pg.local.read_events_range(event_start, self_end).unwrap();
    let self_batch = RemoteApplyCoordinator::project_local_batch(&self_events).events;
    pg.local_journal()
        .mark_local_event_ranges_published(&[LocalEventRange {
            start: event_start,
            end: self_end,
        }])
        .unwrap();
    pg.local_journal()
        .apply_replay_page_atomically(
            vec![DecodedReplayBatch {
                batch_version: 2,
                events: self_batch,
                is_self_batch: true,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 1,
                current_namespace_version: 1,
                flushed_event_seq: event_start,
                next_event_seq: self_end,
                initial_overlay: pg.local_journal().local_overlay_conflicts().unwrap(),
            },
        )
        .unwrap();

    assert_eq!(pg.lookup(ROOT_INO, b"shared").unwrap().ino, canonical);
    assert!(pg.lookup(canonical, b"from-a").is_ok());
    assert!(pg.lookup(canonical, b"from-b").is_ok());
}

#[test]
fn deferred_create_keeps_rejecting_local_and_cross_kind_conflicts() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    replay_foreign_page(
        &pg,
        1,
        create_file_events(ROOT_INO + 11_200, ROOT_INO, b"file"),
    );
    pg.local.create_dir(ROOT_INO, b"mine", 0, 0, 0o755).unwrap();

    for name in [&b"file"[..], b"mine"] {
        let error = pg
            .local
            .apply_namespace_mutations(&[deferred_create_dir(ROOT_INO + 11_300, ROOT_INO, name)])
            .expect_err("only a same-kind replayed entry may be shadowed");
        assert!(
            matches!(&error, MetaError::NamespaceBatchOperation { source, .. }
                if matches!(source.as_ref(), MetaError::EntryExists { .. })),
            "{}: {error}",
            String::from_utf8_lossy(name)
        );
    }
}

#[test]
fn deferred_create_rejects_pending_local_name_matching_base() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let canonical = ROOT_INO + 11_200;
    replay_foreign_page(&pg, 1, create_dir_events(canonical, ROOT_INO, b"shared"));
    pg.local
        .rename_atomic(ROOT_INO, b"shared", ROOT_INO, b"temporary", false, false)
        .unwrap();
    pg.local
        .rename_atomic(ROOT_INO, b"temporary", ROOT_INO, b"shared", false, false)
        .unwrap();

    let error = pg
        .local
        .apply_namespace_mutations(&[deferred_create_dir(ROOT_INO + 11_300, ROOT_INO, b"shared")])
        .expect_err("pending local namespace authority must survive even when it matches base");
    assert!(
        matches!(error, MetaError::NamespaceBatchOperation { source, .. }
        if matches!(*source, MetaError::EntryExists { .. }))
    );
    assert_eq!(pg.lookup(ROOT_INO, b"shared").unwrap().ino, canonical);
}

/// A deferred create of a file a peer published first commits locally and,
/// replaying later in the global order, keeps the name (last writer wins).
#[test]
fn deferred_file_create_over_replayed_file_wins_by_last_writer() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let peer_file = ROOT_INO + 11_400;
    replay_foreign_page(&pg, 1, create_file_events(peer_file, ROOT_INO, b"same.txt"));

    let local_file = ROOT_INO + 11_500;
    pg.local
        .apply_namespace_mutations(&[crate::engine::NamespaceMutation::CreateFile {
            ino: local_file,
            parent: ROOT_INO,
            name: b"same.txt".to_vec(),
            uid: 0,
            gid: 0,
            mode: 0o644,
        }])
        .expect("a create admitted before the peer's file replayed must commit");

    assert_eq!(pg.lookup(ROOT_INO, b"same.txt").unwrap().ino, local_file);
}

#[test]
fn pending_restore_preserves_published_content_across_unprocessed_create_gap() {
    // fix5-hot-debug-20261013-150000-04: the creation prefix remains
    // unprocessed while the later Ready publication range is excluded from replay.
    let (_dir, pg) = temp_pg_engine_for_unit();
    let ino = pg.next_inode().unwrap();
    let mut provisional = InodeAttr::new_file(ino, ROOT_INO, 0, 0, 0o644);
    provisional.content_epoch = 1;
    provisional.upload_state = UploadState::Uploading;
    pg.local.set_attr(&provisional).unwrap();
    let file = pg
        .create_file_with_ino(ino, ROOT_INO, b"pending-create-gap.txt", 0, 0, 0o644)
        .unwrap();
    let create_end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    set_file_state(&pg, file.ino, 233, 1);
    pg.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(77_103, 233))
        .unwrap();
    mark_overlay_objects_uploaded(&pg, file.ino, 1, &[77_103]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
            .unwrap()
    );
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let publication = pg.local.read_events_range(create_end, end).unwrap();
    let projected = RemoteApplyCoordinator::project_local_batch(&publication);
    pg.local_journal()
        .mark_local_event_ranges_published_with_prefix(
            &[LocalEventRange {
                start: create_end,
                end,
            }],
            Some((
                12,
                vec![LocalEventRange {
                    start: create_end,
                    end,
                }],
            )),
        )
        .unwrap();
    pg.local_journal()
        .restore_pending_state_from_local_log()
        .unwrap();
    pg.local_journal()
        .apply_replay_page_atomically(
            vec![DecodedReplayBatch {
                batch_version: 12,
                events: projected.events,
                is_self_batch: true,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 11,
                current_namespace_version: 11,
                flushed_event_seq: pg.flushed_event_seq.load(Ordering::SeqCst),
                next_event_seq: end,
                initial_overlay: pg.local_journal().local_overlay_conflicts().unwrap(),
            },
        )
        .unwrap();
    pg.local_journal()
        .restore_pending_state_from_local_log()
        .unwrap();
    let attr = pg.get_attr(file.ino).unwrap();
    assert_eq!(
        (
            attr.size,
            attr.content_epoch,
            attr.committed_content_epoch,
            attr.upload_state
        ),
        (233, 1, 1, UploadState::Ready),
        "self acknowledgment must retain the published state"
    );
    assert_eq!(lookup_object_ids(&pg, file.ino, 233).unwrap(), vec![77_103]);
}

#[test]
fn later_complete_foreign_publish_does_not_leave_protected_intermediate_attr() {
    // fix5-hot-debug-20261013-150000-07: a local-only Uploaded snapshot
    // remained between already-published ranges before the later foreign append.
    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = create_published_small_file(&pg, ROOT_INO, b"uploaded-gap.txt", 77_104);
    let setup_end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let setup = pg
        .local
        .read_events_range(pg.flushed_event_seq.load(Ordering::SeqCst), setup_end)
        .unwrap();
    apply_visible_self_batch(
        &pg,
        &RemoteApplyCoordinator::project_local_batch(&setup).events,
    )
    .unwrap();
    pg.local_journal()
        .persist_flushed_event_seq(setup_end)
        .unwrap();
    set_file_state(&pg, file.ino, 237, 3);
    pg.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(77_107, 237))
        .unwrap();
    let upload_start = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    mark_overlay_objects_uploaded(&pg, file.ino, 3, &[77_107]);
    let upload_end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 3)
            .unwrap()
    );
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let publication = pg.local.read_events_range(upload_end, end).unwrap();
    let projected = RemoteApplyCoordinator::project_local_batch(&publication);
    pg.local_journal()
        .mark_local_event_ranges_published_with_prefix(
            &[LocalEventRange {
                start: setup_end,
                end: upload_start,
            }],
            Some((
                19,
                vec![LocalEventRange {
                    start: setup_end,
                    end: upload_start,
                }],
            )),
        )
        .unwrap();
    pg.local_journal()
        .mark_local_event_ranges_published_with_prefix(
            &[LocalEventRange {
                start: upload_end,
                end,
            }],
            Some((
                20,
                vec![LocalEventRange {
                    start: upload_end,
                    end,
                }],
            )),
        )
        .unwrap();
    let recent = RecentFlush {
        batch_version: 20,
        overlay: projected.overlay,
    };
    pg.local_journal()
        .apply_replay_page_atomically(
            vec![DecodedReplayBatch {
                batch_version: 20,
                events: projected.events,
                is_self_batch: true,
            }],
            Some(&recent),
            RemoteReplayApplyContext {
                last_seq: 19,
                current_namespace_version: 19,
                flushed_event_seq: pg.flushed_event_seq.load(Ordering::SeqCst),
                next_event_seq: end,
                initial_overlay: pg.local_journal().local_overlay_conflicts().unwrap(),
            },
        )
        .unwrap();
    pg.local_journal()
        .restore_pending_state_from_local_log()
        .unwrap();
    let mut updating = pg.get_attr(file.ino).unwrap();
    updating.content_epoch = 2;
    updating.committed_content_epoch = 1;
    updating.size = 233;
    updating.committed_size = 233;
    updating.upload_state = UploadState::Updating;
    updating.mtime += 1;
    updating.ctime = updating.mtime;
    let mut ready = updating.clone();
    ready.size = 466;
    ready.committed_size = 466;
    ready.committed_content_epoch = 2;
    ready.upload_state = UploadState::Ready;
    let slices = [(0, 233, 77_105), (233, 466, 77_106)]
        .into_iter()
        .enumerate()
        .map(|(index, (start, end, id))| SliceRecord {
            slice_id: SliceId(u64::try_from(index).unwrap()),
            order: SliceOrder(u64::try_from(index).unwrap()),
            range: SliceRange::new(start, end).unwrap(),
            payload: Some(PayloadRef::new_partial(id, end - start)),
            payload_state: PayloadRefState::Published,
        })
        .collect();
    pg.local_journal()
        .apply_replay_page_atomically(
            vec![DecodedReplayBatch {
                batch_version: 21,
                is_self_batch: false,
                events: vec![
                    MetaEvent::SetAttr { attr: updating },
                    MetaEvent::PublishRegularFileBaseSlices {
                        ino: file.ino,
                        chunk_slices: vec![(ChunkId(0), slices)],
                    },
                    MetaEvent::SetAttr { attr: ready },
                ],
            }],
            Some(&recent),
            RemoteReplayApplyContext {
                last_seq: 20,
                current_namespace_version: 20,
                flushed_event_seq: pg.flushed_event_seq.load(Ordering::SeqCst),
                next_event_seq: end,
                initial_overlay: pg.local_journal().local_overlay_conflicts().unwrap(),
            },
        )
        .unwrap();
    pg.local_journal()
        .restore_pending_state_from_local_log()
        .unwrap();
    let attr = pg.get_attr(file.ino).unwrap();
    assert_eq!(
        (
            attr.size,
            attr.content_epoch,
            attr.committed_content_epoch,
            attr.upload_state
        ),
        (466, 2, 2, UploadState::Ready),
        "final Ready publication must supersede its intermediate Updating attr"
    );
    assert_eq!(
        lookup_object_ids(&pg, file.ino, 466).unwrap(),
        vec![77_105, 77_106]
    );
}

#[test]
fn renamed_empty_draft_stays_out_of_pg_after_local_unlink() {
    // generic/011: an empty file renamed and then unlinked must not leave a
    // hidden name that keeps its directory from being removed.
    let (_dir, pg) = temp_pg_engine_for_unit();
    let dir = pg
        .create_dir(ROOT_INO, b"stress.0", 0, 0, 0o755)
        .expect("mkdir stress dir");
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack setup");

    pg.create_file(dir.ino, b"entry.1", 0, 0, 0o644)
        .expect("create empty draft");
    pg.rename_atomic(dir.ino, b"entry.1", dir.ino, b"entry.2", true, false)
        .expect("rename empty draft");
    let rename_end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("rename end");
    let events = pg
        .local
        .read_events_range(start, rename_end)
        .expect("read draft events");
    let projected = RemoteApplyCoordinator::project_local_batch(&events);
    assert_eq!(
        projected.visible_ops, 0,
        "an empty draft's rename must stay out of PG like its create: {:?}",
        projected.events
    );

    pg.unlink(dir.ino, b"entry.2")
        .expect("unlink renamed draft");
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("unlink end");
    // The flusher retires the draft-only unlink window without publishing it.
    pg.local_journal()
        .complete_local_event_ranges(&[LocalEventRange {
            start: rename_end,
            end,
        }])
        .expect("retire local-only unlink");
    let overlay = pg
        .local_journal()
        .local_overlay_conflicts()
        .expect("overlay");
    apply_self_replay(&pg, projected.events, start, end, overlay);

    pg.rmdir(ROOT_INO, b"stress.0")
        .expect("the stress directory must be empty after replay");
}

#[test]
fn empty_draft_renamed_over_published_file_publishes_only_the_removal() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let dir = pg
        .create_dir(ROOT_INO, b"stress.1", 0, 0, 0o755)
        .expect("mkdir stress dir");
    let published = create_published_small_file(&pg, dir.ino, b"entry.2", 77_301);
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.local_journal()
        .persist_flushed_event_seq(start)
        .expect("ack setup");

    pg.create_file(dir.ino, b"entry.1", 0, 0, 0o644)
        .expect("create empty draft");
    pg.rename_atomic(dir.ino, b"entry.1", dir.ino, b"entry.2", true, false)
        .expect("rename draft over published file");
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("rename end");
    let events = pg.local.read_events_range(start, end).expect("read events");
    let projected = RemoteApplyCoordinator::project_local_batch(&events);

    assert!(
        projected.events.iter().any(|event| matches!(
            event,
            MetaEvent::RemoveEntry { parent, name } if *parent == dir.ino && name == b"entry.2"
        )),
        "peers must drop the replaced name: {:?}",
        projected.events
    );
    assert!(
        projected.events.iter().any(|event| matches!(
            event,
            MetaEvent::RemoveAttr { ino } if *ino == published.ino
        )),
        "peers must retire the replaced inode: {:?}",
        projected.events
    );
    let dir_after = pg.local.get_attr(dir.ino).expect("dir attr");
    assert!(
        projected.events.iter().any(|event| matches!(
            event,
            MetaEvent::SetAttr { attr } if *attr == dir_after
        )),
        "peers must receive the parent's removal times: {:?}",
        projected.events
    );
    assert!(
        !projected.events.iter().any(|event| matches!(
            event,
            MetaEvent::RenameEntry { .. } | MetaEvent::AddEntry { .. }
        )),
        "the draft's own binding must stay local: {:?}",
        projected.events
    );
    assert!(
        RemoteApplyCoordinator::matching_local_prefix(&events, &projected.events, None)
            .expect("match projected prefix")
            .is_some(),
        "the self batch must still acknowledge its local prefix"
    );
}

#[test]
fn self_batch_after_hidden_draft_rename_matches_its_local_prefix() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event start");
    pg.create_file(ROOT_INO, b"draft.a", 0, 0, 0o644)
        .expect("create empty draft");
    pg.rename_atomic(ROOT_INO, b"draft.a", ROOT_INO, b"draft.b", true, false)
        .expect("rename empty draft");
    pg.create_dir(ROOT_INO, b"visible", 0, 0, 0o755)
        .expect("mkdir after the hidden rename");
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
    let events = pg.local.read_events_range(start, end).expect("read events");
    let projected = RemoteApplyCoordinator::project_local_batch(&events);

    assert!(
        !projected
            .events
            .iter()
            .any(|event| matches!(event, MetaEvent::RenameEntry { .. })),
        "the draft rename must stay local: {:?}",
        projected.events
    );
    assert_eq!(
        RemoteApplyCoordinator::matching_local_prefix(&events, &projected.events, None)
            .expect("match projected prefix"),
        Some(events.len()),
        "the self batch must acknowledge the whole window"
    );
}

#[test]
fn superseded_self_publish_keeps_serving_attr_while_later_publish_is_unreplayed() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = create_published_small_file(&pg, ROOT_INO, b"unreplayed-later-publish.bin", 77_320);
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    pg.local_journal().persist_flushed_event_seq(start).unwrap();
    let mut first_end = 0;
    for (object_id, epoch, size) in [(77_321, 2, 152), (77_322, 3, 304)] {
        set_file_state(&pg, file.ino, size, epoch);
        pg.stage_payload_slice(
            file.ino,
            0,
            &PayloadRef::new_partial(object_id, size as u32),
        )
        .unwrap();
        mark_overlay_objects_uploaded(&pg, file.ino, epoch, &[object_id]);
        assert!(
            pg.publish_regular_file_overlay_to_base_if_matches(file.ino, epoch)
                .unwrap()
        );
        if first_end == 0 {
            first_end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
        }
    }
    let end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let latest_attr = pg.get_attr(file.ino).unwrap();
    // Both publications reached PostgreSQL, so neither reserves local overlay conflicts.
    let first = LocalEventRange {
        start,
        end: first_end,
    };
    let later = LocalEventRange {
        start: first_end,
        end,
    };
    pg.local_journal()
        .mark_local_event_ranges_published_with_prefix(&[first], Some((20, vec![first])))
        .unwrap();
    pg.local_journal()
        .mark_local_event_ranges_published_with_prefix(&[later], Some((21, vec![later])))
        .unwrap();
    let batch = RemoteApplyCoordinator::project_local_batch(
        &pg.local.read_events_range(start, first_end).unwrap(),
    );
    pg.local_journal()
        .apply_replay_page_atomically(
            vec![DecodedReplayBatch {
                batch_version: 20,
                events: batch.events,
                is_self_batch: true,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 19,
                current_namespace_version: 0,
                flushed_event_seq: start,
                next_event_seq: end,
                initial_overlay: OverlayConflictSets::default(),
            },
        )
        .unwrap();
    assert_eq!(
        pg.get_attr(file.ino).unwrap(),
        latest_attr,
        "skipping an older self publication must not roll serving attrs back to the older base"
    );
    assert_eq!(lookup_object_ids(&pg, file.ino, 304).unwrap(), vec![77_322]);

    let batch = RemoteApplyCoordinator::project_local_batch(
        &pg.local.read_events_range(first_end, end).unwrap(),
    );
    pg.local_journal()
        .apply_replay_page_atomically(
            vec![DecodedReplayBatch {
                batch_version: 21,
                events: batch.events,
                is_self_batch: true,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: 20,
                current_namespace_version: 0,
                flushed_event_seq: first_end,
                next_event_seq: end,
                initial_overlay: OverlayConflictSets::default(),
            },
        )
        .unwrap();
    assert_eq!(pg.local.get_base_attr(file.ino).unwrap(), Some(latest_attr));
}

fn replay_self_batch(pg: &PgMetaEngine, version: i64, events: Vec<MetaEvent>, flushed: u64) {
    pg.local_journal()
        .apply_replay_page_atomically(
            vec![DecodedReplayBatch {
                batch_version: version,
                events,
                is_self_batch: true,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: version - 1,
                current_namespace_version: 0,
                flushed_event_seq: flushed,
                next_event_seq: pg.local.get_counter(NEXT_EVENT_SEQ).unwrap(),
                initial_overlay: OverlayConflictSets::default(),
            },
        )
        .unwrap();
}

#[test]
fn self_publish_without_journal_boundary_preserves_later_local_graph() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = create_published_small_file(&pg, ROOT_INO, b"no-boundary-rewrite.bin", 77_340);
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    pg.local_journal().persist_flushed_event_seq(start).unwrap();
    let mut first_end = 0;
    for object_id in [77_341, 77_342] {
        set_file_state(&pg, file.ino, 152, 2);
        pg.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(object_id, 152))
            .unwrap();
        mark_overlay_objects_uploaded(&pg, file.ino, 2, &[object_id]);
        assert!(
            pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 2)
                .unwrap()
        );
        if first_end == 0 {
            first_end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
        }
    }
    let older = RemoteApplyCoordinator::project_local_batch(
        &pg.local.read_events_range(start, first_end).unwrap(),
    );
    // The cursor is past the older publication, so it matches no journal prefix.
    replay_self_batch(&pg, 20, older.events, first_end);
    assert_eq!(lookup_object_ids(&pg, file.ino, 152).unwrap(), vec![77_342]);
}

#[test]
fn self_publish_without_journal_boundary_still_applies_its_own_graph() {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let other = pg
        .create_file(ROOT_INO, b"no-boundary-other.bin", 0, 0, 0o644)
        .unwrap();
    let file = create_published_small_file(&pg, ROOT_INO, b"no-boundary-own.bin", 77_343);
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    pg.local_journal().persist_flushed_event_seq(start).unwrap();
    set_file_state(&pg, file.ino, 152, 2);
    pg.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(77_344, 152))
        .unwrap();
    mark_overlay_objects_uploaded(&pg, file.ino, 2, &[77_344]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 2)
            .unwrap()
    );
    let attr = pg.get_attr(file.ino).unwrap();
    let mut events = RemoteApplyCoordinator::project_local_batch(
        &pg.local
            .read_events_range(start, pg.local.get_counter(NEXT_EVENT_SEQ).unwrap())
            .unwrap(),
    )
    .events;
    // An extra event defeats the prefix match while the journal still holds this graph.
    events.insert(0, MetaEvent::SetAttr { attr: other });
    replay_self_batch(&pg, 20, events, start);
    assert_eq!(pg.local.get_base_attr(file.ino).unwrap(), Some(attr));
    assert_eq!(lookup_object_ids(&pg, file.ino, 152).unwrap(), vec![77_344]);
}

fn assert_self_publish_stays_out_of_truncated_chunk(new_size: u32) {
    let (_dir, pg) = temp_pg_engine_for_unit();
    let file = pg
        .create_file(ROOT_INO, b"removed-chunk.bin", 0, 0, 0o644)
        .unwrap();
    let chunk = u64::from(DEFAULT_CHUNK_SIZE);
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    pg.local_journal().persist_flushed_event_seq(start).unwrap();
    set_file_state(&pg, file.ino, chunk + 4096, 2);
    pg.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(77_350, 4096))
        .unwrap();
    pg.stage_payload_slice(
        file.ino,
        DEFAULT_CHUNK_SIZE / DEFAULT_BLOCK_SIZE,
        &PayloadRef::new_partial(77_351, 4096),
    )
    .unwrap();
    mark_overlay_objects_uploaded(&pg, file.ino, 2, &[77_350, 77_351]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 2)
            .unwrap()
    );
    let first_end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let older_events = pg.local.read_events_range(start, first_end).unwrap();

    let mut attr = pg.get_attr(file.ino).unwrap();
    attr.size = u64::from(new_size);
    attr.content_epoch = 3;
    attr.mtime = InodeAttr::now_nanos();
    attr.ctime = attr.mtime;
    // Same tombstones as the VFS truncate path.
    pg.flush_regular_file_overlay_slices_with_attr(
        file.ino,
        &[
            (
                ChunkId(0),
                vec![SliceRecord::tombstone(
                    SliceId(0),
                    SliceOrder(0),
                    SliceRange::new(new_size, DEFAULT_CHUNK_SIZE).unwrap(),
                )],
            ),
            (
                ChunkId(1),
                vec![SliceRecord::tombstone(
                    SliceId(0),
                    SliceOrder(0),
                    SliceRange::new(0, DEFAULT_CHUNK_SIZE).unwrap(),
                )],
            ),
        ],
        Some(&attr),
    )
    .unwrap();
    if new_size > 0 {
        pg.stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(77_352, new_size))
            .unwrap();
        mark_overlay_objects_uploaded(&pg, file.ino, 3, &[77_352]);
    }
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file.ino, 3)
            .unwrap()
    );
    let chunk_payload = |pg: &PgMetaEngine| {
        pg.lookup_regular_file_slices(file.ino, chunk, 4096)
            .unwrap()
            .into_iter()
            .filter_map(|span| span.payload.map(|payload| payload.object_id))
            .collect::<Vec<_>>()
    };
    assert!(
        chunk_payload(&pg).is_empty(),
        "later publish removes chunk 1"
    );

    // Transport splitting can deliver the older publish with no ready attr beside it.
    let publish_only = older_events
        .into_iter()
        .filter(|event| matches!(event, MetaEvent::PublishRegularFileBaseSlices { .. }))
        .collect::<Vec<_>>();
    assert_eq!(publish_only.len(), 1);
    replay_self_batch(&pg, 20, publish_only, start);
    assert!(
        chunk_payload(&pg).is_empty(),
        "an older own publish must not bring removed chunk bytes back"
    );
}

#[test]
fn self_publish_does_not_fill_chunk_removed_by_later_truncate() {
    assert_self_publish_stays_out_of_truncated_chunk(4096);
}

#[test]
fn self_publish_does_not_fill_chunk_removed_by_later_truncate_to_zero() {
    assert_self_publish_stays_out_of_truncated_chunk(0);
}

/// When the first writer's publication reaches the second writer.
#[derive(Clone, Copy, Debug)]
enum FirstPublicationArrives {
    BeforeLocalPublish,
    AfterLocalPublish,
    /// The local publication is already in PostgreSQL at a later version, so its
    /// journal range no longer protects the inode from the older foreign batch.
    AfterLocalFlush,
}

/// One publication per writer, with `first` ahead of `second` in PostgreSQL.
#[derive(Clone, Copy, Debug)]
struct ConflictingPublications {
    first_epoch: u64,
    first_size: u32,
    second_epoch: u64,
    second_size: u32,
    /// The second writer also wrote first in wall-clock time, so its attr has older timestamps.
    second_wrote_first: bool,
    arrives: FirstPublicationArrives,
}

fn replay_conflict_batch(pg: &PgMetaEngine, version: i64, events: &[MetaEvent], is_self: bool) {
    let next_event_seq = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    pg.local_journal()
        .apply_replay_page_atomically(
            vec![DecodedReplayBatch {
                batch_version: version,
                events: events.to_vec(),
                is_self_batch: is_self,
            }],
            None,
            RemoteReplayApplyContext {
                last_seq: version - 1,
                current_namespace_version: 0,
                flushed_event_seq: pg.flushed_event_seq.load(Ordering::SeqCst),
                next_event_seq,
                initial_overlay: pg.local_journal().local_overlay_conflicts().unwrap(),
            },
        )
        .unwrap();
}

/// Returns each client that does not end on the later PostgreSQL publication.
fn conflicting_publication_mismatches(case: ConflictingPublications) -> Vec<String> {
    const FIRST_VERSION: i64 = 20;
    const SECOND_VERSION: i64 = 21;
    const FIRST_OBJECT: u64 = 77_401;
    const SECOND_OBJECT: u64 = 77_402;
    let (_first_dir, first) = temp_pg_engine_for_unit();
    let (_second_dir, second) = temp_pg_engine_for_unit();
    let (_peer_dir, peer) = temp_pg_engine_for_unit();

    let start = first.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let file = create_published_small_file(&first, ROOT_INO, b"conflict.bin", 77_400);
    let seed_end = first.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let seed = RemoteApplyCoordinator::project_local_batch(
        &first.local.read_events_range(start, seed_end).unwrap(),
    )
    .events;
    replay_conflict_batch(&first, 10, &seed, true);
    first
        .local_journal()
        .persist_flushed_event_seq(seed_end)
        .unwrap();
    replay_conflict_batch(&second, 10, &seed, false);
    replay_conflict_batch(&peer, 10, &seed, false);
    let second_start = second.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    second
        .local_journal()
        .persist_flushed_event_seq(second_start)
        .unwrap();

    let stage_second = || {
        set_file_state(
            &second,
            file.ino,
            u64::from(case.second_size),
            case.second_epoch,
        );
        second
            .stage_payload_slice(
                file.ino,
                0,
                &PayloadRef::new_partial(SECOND_OBJECT, case.second_size),
            )
            .unwrap();
        mark_overlay_objects_uploaded(&second, file.ino, case.second_epoch, &[SECOND_OBJECT]);
    };
    if case.second_wrote_first {
        stage_second();
    }
    set_file_state(
        &first,
        file.ino,
        u64::from(case.first_size),
        case.first_epoch,
    );
    first
        .stage_payload_slice(
            file.ino,
            0,
            &PayloadRef::new_partial(FIRST_OBJECT, case.first_size),
        )
        .unwrap();
    mark_overlay_objects_uploaded(&first, file.ino, case.first_epoch, &[FIRST_OBJECT]);
    assert!(
        first
            .publish_regular_file_overlay_to_base_if_matches(file.ino, case.first_epoch)
            .unwrap()
    );
    let first_end = first.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let first_batch = RemoteApplyCoordinator::project_local_batch(
        &first.local.read_events_range(seed_end, first_end).unwrap(),
    )
    .events;
    if !case.second_wrote_first {
        stage_second();
    }

    let publish_second = || {
        assert!(
            second
                .publish_regular_file_overlay_to_base_if_matches(file.ino, case.second_epoch)
                .unwrap(),
            "the second writer's upload must still own its epoch: {case:?}"
        );
        let second_end = second.local.get_counter(NEXT_EVENT_SEQ).unwrap();
        (
            second_end,
            RemoteApplyCoordinator::project_local_batch(
                &second
                    .local
                    .read_events_range(second_start, second_end)
                    .unwrap(),
            )
            .events,
        )
    };
    let second_batch = match case.arrives {
        FirstPublicationArrives::BeforeLocalPublish => {
            replay_conflict_batch(&second, FIRST_VERSION, &first_batch, false);
            publish_second().1
        }
        FirstPublicationArrives::AfterLocalPublish => {
            let (_, batch) = publish_second();
            replay_conflict_batch(&second, FIRST_VERSION, &first_batch, false);
            batch
        }
        FirstPublicationArrives::AfterLocalFlush => {
            let (second_end, batch) = publish_second();
            let range = LocalEventRange {
                start: second_start,
                end: second_end,
            };
            second
                .local_journal()
                .mark_local_event_ranges_published_with_prefix(
                    &[range],
                    Some((SECOND_VERSION, vec![range])),
                )
                .unwrap();
            replay_conflict_batch(&second, FIRST_VERSION, &first_batch, false);
            batch
        }
    };

    replay_conflict_batch(&first, FIRST_VERSION, &first_batch, true);
    replay_conflict_batch(&peer, FIRST_VERSION, &first_batch, false);
    replay_conflict_batch(&first, SECOND_VERSION, &second_batch, false);
    replay_conflict_batch(&second, SECOND_VERSION, &second_batch, true);
    replay_conflict_batch(&peer, SECOND_VERSION, &second_batch, false);

    let expected = (
        u64::from(case.second_size),
        case.second_epoch,
        vec![SECOND_OBJECT],
    );
    [("first", &first), ("second", &second), ("peer", &peer)]
        .into_iter()
        .filter_map(|(name, client)| {
            let attr = client.get_attr(file.ino).unwrap();
            let actual = (
                attr.size,
                attr.committed_content_epoch,
                lookup_object_ids(client, file.ino, attr.size).unwrap(),
            );
            (actual != expected)
                .then(|| format!("{name}: {actual:?} instead of {expected:?} in {case:?}"))
        })
        .collect()
}

#[test]
fn conflicting_publications_converge_on_later_postgresql_write() {
    let mut mismatches = Vec::new();
    for (first_epoch, first_size, second_epoch, second_size) in [
        (3, 217, 2, 426),
        (3, 426, 2, 217),
        (2, 426, 2, 217),
        (2, 217, 2, 426),
    ] {
        for second_wrote_first in [false, true] {
            for arrives in [
                FirstPublicationArrives::BeforeLocalPublish,
                FirstPublicationArrives::AfterLocalPublish,
                FirstPublicationArrives::AfterLocalFlush,
            ] {
                mismatches.extend(conflicting_publication_mismatches(
                    ConflictingPublications {
                        first_epoch,
                        first_size,
                        second_epoch,
                        second_size,
                        second_wrote_first,
                        arrives,
                    },
                ));
            }
        }
    }
    assert!(
        mismatches.is_empty(),
        "clients diverged from PostgreSQL order:\n{}",
        mismatches.join("\n")
    );
}

const RACED_NAME: &[u8] = b"slot.txt";

/// Publishes a create and rename of `RACED_NAME` that crossed its writer's upload, so
/// replaying the batch hides any other writer's `RACED_NAME` from before its flush.
fn racing_rename_batch(first: &PgMetaEngine) -> Vec<MetaEvent> {
    let first_start = first.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    first
        .local_journal()
        .persist_flushed_event_seq(first_start)
        .unwrap();
    let first_file = first
        .create_file(ROOT_INO, RACED_NAME, 0, 0, 0o644)
        .unwrap();
    set_file_state(first, first_file.ino, 64, 1);
    first
        .stage_payload_slice(first_file.ino, 0, &PayloadRef::new_partial(77_410, 64))
        .unwrap();
    first
        .rename_atomic(
            ROOT_INO,
            RACED_NAME,
            ROOT_INO,
            b"slot-renamed.txt",
            true,
            false,
        )
        .unwrap();
    mark_overlay_objects_uploaded(first, first_file.ino, 1, &[77_410]);
    assert!(
        first
            .publish_regular_file_overlay_to_base_if_matches(first_file.ino, 1)
            .unwrap()
    );
    let first_end = first.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    RemoteApplyCoordinator::project_local_batch(
        &first
            .local
            .read_events_range(first_start, first_end)
            .unwrap(),
    )
    .events
}

fn assert_raced_name_announced(
    label: &str,
    created: Ino,
    second: &PgMetaEngine,
    intents: &[crate::coherence::InvalidationIntent],
) {
    use crate::coherence::InvalidationIntent;

    assert_eq!(
        second
            .lookup(ROOT_INO, RACED_NAME)
            .ok()
            .map(|attr| attr.ino),
        Some(created),
        "{label}: the creator keeps its name"
    );
    assert!(
        intents.iter().any(|intent| matches!(
            intent,
            InvalidationIntent::Entry { parent: ROOT_INO, name, ino, .. }
                if name == RACED_NAME && *ino == Some(created)
        )),
        "{label}: the restored name must be announced: {intents:?}"
    );
    assert!(
        intents.contains(&InvalidationIntent::Directory { ino: ROOT_INO }),
        "{label}: the restored name must refresh the directory: {intents:?}"
    );
}

/// The Linux bridge reuses a directory snapshot and negative lookups until an intent
/// bumps the directory generation, so a silent restore stays hidden from the mount.
#[test]
fn self_replay_announces_a_name_that_foreign_replay_hid() {
    for arrives in [
        FirstPublicationArrives::AfterLocalPublish,
        FirstPublicationArrives::AfterLocalFlush,
    ] {
        let (_first_dir, first) = temp_pg_engine_for_unit();
        let (_second_dir, second) = temp_pg_engine_for_unit();
        // Different clients allocate inodes from different ranges in production.
        second.next_inode().unwrap();
        let second_start = second.local.get_counter(NEXT_EVENT_SEQ).unwrap();
        second
            .local_journal()
            .persist_flushed_event_seq(second_start)
            .unwrap();

        let first_batch = racing_rename_batch(&first);
        let created = create_published_small_file(&second, ROOT_INO, RACED_NAME, 77_411);
        let second_end = second.local.get_counter(NEXT_EVENT_SEQ).unwrap();
        let second_batch = RemoteApplyCoordinator::project_local_batch(
            &second
                .local
                .read_events_range(second_start, second_end)
                .unwrap(),
        )
        .events;
        if matches!(arrives, FirstPublicationArrives::AfterLocalFlush) {
            let range = LocalEventRange {
                start: second_start,
                end: second_end,
            };
            second
                .local_journal()
                .mark_local_event_ranges_published_with_prefix(&[range], Some((21, vec![range])))
                .unwrap();
        }
        replay_conflict_batch(&second, 20, &first_batch, false);
        assert!(
            second.lookup(ROOT_INO, RACED_NAME).is_err(),
            "{arrives:?}: the race needs foreign replay to hide the name"
        );
        journaled_invalidation_intents(&second);

        replay_conflict_batch(&second, 21, &second_batch, true);
        assert_raced_name_announced(
            &format!("{arrives:?}"),
            created.ino,
            &second,
            &journaled_invalidation_intents(&second),
        );
    }
}

/// Self replay rebases a published prefix whose own batch has not replayed yet, so it can
/// restore a name that no event of the replayed batch touches.
#[test]
fn self_replay_announces_a_hidden_name_restored_by_an_unreplayed_prefix() {
    let (_first_dir, first) = temp_pg_engine_for_unit();
    let (_second_dir, second) = temp_pg_engine_for_unit();
    second.next_inode().unwrap();
    let start = second.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    second
        .local_journal()
        .persist_flushed_event_seq(start)
        .unwrap();

    let first_batch = racing_rename_batch(&first);
    create_published_small_file(&second, ROOT_INO, b"earlier.txt", 77_412);
    let boundary = second.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let created = create_published_small_file(&second, ROOT_INO, RACED_NAME, 77_411);
    let end = second.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let earlier_batch = RemoteApplyCoordinator::project_local_batch(
        &second.local.read_events_range(start, boundary).unwrap(),
    )
    .events;
    for (version, range) in [
        (
            21,
            LocalEventRange {
                start,
                end: boundary,
            },
        ),
        (
            22,
            LocalEventRange {
                start: boundary,
                end,
            },
        ),
    ] {
        second
            .local_journal()
            .mark_local_event_ranges_published_with_prefix(&[range], Some((version, vec![range])))
            .unwrap();
    }

    replay_conflict_batch(&second, 20, &first_batch, false);
    assert!(
        second.lookup(ROOT_INO, RACED_NAME).is_err(),
        "the race needs foreign replay to hide the name"
    );
    journaled_invalidation_intents(&second);

    replay_conflict_batch(&second, 21, &earlier_batch, true);
    assert_raced_name_announced(
        "unreplayed prefix",
        created.ino,
        &second,
        &journaled_invalidation_intents(&second),
    );
}

#[test]
fn restore_payload_fork_hides_old_committed_identity_until_fresh_publication() {
    let mut old = InodeAttr::new_file(42, ROOT_INO, 0, 0, 0o600);
    old.size = 7;
    old.committed_size = 7;
    old.content_epoch = 1;
    old.committed_content_epoch = 1;
    old.upload_state = UploadState::Ready;
    let mut fork = old.clone();
    fork.content_epoch = 2;
    fork.committed_size = 0;
    fork.committed_content_epoch = 0;
    fork.upload_state = UploadState::Updating;
    let entry = DirEntryValue {
        ino: 42,
        kind: FileType::RegularFile,
    };
    let events = vec![
        MetaEvent::SetAttr { attr: old },
        MetaEvent::SetAttr { attr: fork },
        MetaEvent::AddEntry {
            parent: ROOT_INO,
            name: b"restored".to_vec(),
            entry,
        },
    ];
    let projected = RemoteApplyCoordinator::project_local_batch(&events);
    assert!(
        !projected
            .events
            .iter()
            .any(|event| matches!(event, MetaEvent::AddEntry { .. })),
        "an earlier committed generation does not publish a fresh restore payload"
    );
}

#[test]
fn discarded_restore_stage_overlay_never_projects_shared_payload_reference() {
    let mut stage = InodeAttr::new_file(42, ROOT_INO, 0, 0, 0o600);
    stage.size = 7;
    stage.content_epoch = 1;
    let events = vec![
        MetaEvent::SetAttr { attr: stage },
        MetaEvent::SetRegularFileOverlaySlices {
            ino: 42,
            chunk_slices: vec![(
                ChunkId(0),
                vec![SliceRecord::new(
                    SliceId(1),
                    SliceOrder(1),
                    SliceRange::new(0, 7).unwrap(),
                    PayloadRef::new_full(9001, 7),
                )],
            )],
        },
        MetaEvent::RemoveAttr { ino: 42 },
    ];
    let projected = RemoteApplyCoordinator::project_local_batch(&events);
    assert!(
        projected.events.is_empty(),
        "stage overlay and its removal must stay local"
    );
    assert!(!projected.needs_local_replay);
}

#[test]
fn restore_keeps_namespace_journal_pending_until_all_fresh_payloads_are_ready() {
    use crate::trash::{RETAINED_RECEIPT_XATTR, RetainedEntry, RetainedEntryState};
    let receipt = RetainedEntry {
        version: 1,
        revision: 1,
        receipt: 10,
        inode: 42,
        original_parent: ROOT_INO,
        original_name: b"source".to_vec(),
        deleted_at_unix_secs: 1,
        state: RetainedEntryState::Restored {
            parent: ROOT_INO,
            name: b"restored".to_vec(),
        },
    };
    let mut fork = InodeAttr::new_file(42, ROOT_INO, 0, 0, 0o600);
    fork.size = 7;
    fork.content_epoch = 2;
    fork.upload_state = UploadState::Updating;
    let events = vec![
        MetaEvent::SetXattr {
            ino: 10,
            name: RETAINED_RECEIPT_XATTR.to_vec(),
            value: serde_json::to_vec(&receipt).unwrap(),
            flags: 0,
        },
        MetaEvent::SetAttr { attr: fork },
        MetaEvent::AddEntry {
            parent: ROOT_INO,
            name: b"restored".to_vec(),
            entry: DirEntryValue {
                ino: 42,
                kind: FileType::RegularFile,
            },
        },
        MetaEvent::RemoveAttr { ino: 99 },
    ];
    let projected = RemoteApplyCoordinator::project_local_batch(&events);
    assert!(projected.needs_local_replay);
    assert!(
        projected.events.is_empty(),
        "later cleanup must not acknowledge hidden restore names"
    );
}

#[test]
fn rename_ordered_after_foreign_unlink_does_not_resurrect_bodyless_inode() {
    // PG order: one client's unlink retires the inode, then another client's
    // rename of the old name publishes. Every replica, including the renamer
    // replaying its own batch, must keep the unlink instead of binding the new
    // name to an inode whose published body the unlink already discarded.
    let (_a_dir, a) = temp_pg_engine_for_unit();
    let (_b_dir, b) = temp_pg_engine_for_unit();
    let (_c_dir, c) = temp_pg_engine_for_unit();
    let setup_start = a.local.get_counter(NEXT_EVENT_SEQ).expect("setup start");
    let file = create_published_small_file(&a, ROOT_INO, b"file.txt", 77_100);
    let setup_end = a.local.get_counter(NEXT_EVENT_SEQ).expect("setup end");
    a.local_journal()
        .persist_flushed_event_seq(setup_end)
        .expect("ack published setup");
    apply_projected_remote_range(&a, &b, setup_start, setup_end);
    apply_projected_remote_range(&a, &c, setup_start, setup_end);

    let projected = |pg: &PgMetaEngine, start| {
        let end = pg.local.get_counter(NEXT_EVENT_SEQ).expect("event end");
        let events = pg.local.read_events_range(start, end).expect("events");
        (end, RemoteApplyCoordinator::project_remote_events(&events))
    };
    let unlink_start = b.local.get_counter(NEXT_EVENT_SEQ).expect("unlink start");
    b.unlink(ROOT_INO, b"file.txt").expect("peer unlink");
    let (_, unlink) = projected(&b, unlink_start);
    let rename_start = a.local.get_counter(NEXT_EVENT_SEQ).expect("rename start");
    a.rename(ROOT_INO, b"file.txt", ROOT_INO, b"renamed.txt")
        .expect("local rename");
    let (rename_end, rename) = projected(&a, rename_start);
    assert!(
        rename
            .iter()
            .any(|event| matches!(event, MetaEvent::RenameEntry { .. })),
        "rename must be remote-visible"
    );

    let page = |self_rename| {
        vec![
            DecodedReplayBatch {
                batch_version: 2,
                events: unlink.clone(),
                is_self_batch: false,
            },
            DecodedReplayBatch {
                batch_version: 3,
                events: rename.clone(),
                is_self_batch: self_rename,
            },
        ]
    };
    apply_decoded_foreign_batches_locked(&c, page(false), None, 1).expect("replica replay");
    a.local_journal()
        .mark_local_event_ranges_published(&[LocalEventRange {
            start: rename_start,
            end: rename_end,
        }])
        .expect("publish rename");
    let mut renamer_page = page(true);
    let self_page = renamer_page.split_off(1);
    // The renamer may replay the unlink before its own batch arrives.
    apply_decoded_foreign_batches_locked(&a, renamer_page, None, 1).expect("renamer replay");
    apply_decoded_foreign_batches_locked(&a, self_page, None, 2).expect("renamer self replay");

    for (label, pg) in [("replica", &c), ("renamer", &a)] {
        assert!(pg.lookup(ROOT_INO, b"file.txt").is_err(), "{label}: source");
        assert!(
            pg.lookup(ROOT_INO, b"renamed.txt").is_err(),
            "{label}: rename after unlink must not bind a retired inode"
        );
        assert!(
            pg.get_attr(file.ino).is_err(),
            "{label}: retired inode attr"
        );
    }
}

#[test]
fn foreign_unrelated_remove_attr_does_not_grandfather_live_pending_restored_file() {
    use crate::schema::{ChunkId, PayloadRefState, SliceId, SliceOrder, SliceRange, SliceRecord};
    use crate::trash::{MetaVolumeSettings, RetainedSourceFence};

    let (_dir, pg) = temp_pg_engine_for_unit();
    pg.local.compare_and_set_trash_days(0, 7).unwrap().unwrap();
    let stage_exact_small = |ino: Ino, object_id: u64| {
        set_file_state(&pg, ino, 64, 1);
        let mut slice = SliceRecord::new(
            SliceId(0),
            SliceOrder(0),
            SliceRange::new(0, 64).unwrap(),
            PayloadRef::new_partial(object_id, 64),
        );
        slice.payload_state = PayloadRefState::LocalOnly;
        pg.flush_regular_file_overlay_slices(ino, &[(ChunkId(0), vec![slice])])
            .unwrap();
    };
    let start = pg.local.get_counter(NEXT_EVENT_SEQ).expect("start");
    let unrelated = pg.create_file(ROOT_INO, b"unrelated", 0, 0, 0o644).unwrap();
    let dest = pg.create_dir(ROOT_INO, b"dest", 0, 0, 0o755).unwrap();
    let store = pg.create_dir(ROOT_INO, b"private", 0, 0, 0o700).unwrap();

    let source1 = pg.create_dir(ROOT_INO, b"source1", 0, 0, 0o755).unwrap();
    let file1 = create_published_small_file(&pg, source1.ino, b"file1", 91_001);
    let receipt1 = pg.next_inode().unwrap();
    pg.local
        .retain_namespace_entry(ROOT_INO, b"source1", store.ino, receipt1)
        .unwrap();

    let source2 = pg.create_dir(ROOT_INO, b"source2", 0, 0, 0o755).unwrap();
    let file2 = create_published_small_file(&pg, source2.ino, b"file2", 91_002);
    let receipt2 = pg.next_inode().unwrap();
    pg.local
        .retain_namespace_entry(ROOT_INO, b"source2", store.ino, receipt2)
        .unwrap();

    let ack_end = pg.local.get_counter(NEXT_EVENT_SEQ).unwrap();
    let setup_events = pg.local.read_events_range(start, ack_end).unwrap();
    pg.local
        .apply_replica_events_to_base(&RemoteApplyCoordinator::project_remote_events(
            &setup_events,
        ))
        .unwrap();
    pg.local_journal()
        .persist_flushed_event_seq(ack_end)
        .unwrap();

    // Restore source1 and locally promote file1 to Ready at restore_epoch1.
    let stage1 = pg.create_dir(receipt1, b"stage1", 0, 0, 0o755).unwrap();
    let stage1_file = pg.create_file(stage1.ino, b"file1", 0, 0, 0o644).unwrap();
    stage_exact_small(stage1_file.ino, 93_001);
    let fences1: Vec<_> = [source1.ino, file1.ino]
        .into_iter()
        .map(|ino| {
            let attr = pg.get_attr(ino).unwrap();
            RetainedSourceFence {
                ino,
                ctime: attr.ctime,
                size: attr.size,
                content_epoch: attr.content_epoch,
            }
        })
        .collect();
    let restored1 = pg
        .local
        .restore_retained_entry(receipt1, dest.ino, b"restored1", b"stage1", &fences1)
        .unwrap();
    let restore_epoch1 = restored1.upload_epochs[&file1.ino];
    mark_overlay_objects_uploaded(&pg, file1.ino, restore_epoch1, &[93_001]);
    assert!(
        pg.publish_regular_file_overlay_to_base_if_matches(file1.ino, restore_epoch1)
            .unwrap()
    );

    // Restore source2 and keep file2 unpromoted in overlay at restore_epoch2.
    let stage2 = pg.create_dir(receipt2, b"stage2", 0, 0, 0o755).unwrap();
    let stage2_file = pg.create_file(stage2.ino, b"file2", 0, 0, 0o644).unwrap();
    stage_exact_small(stage2_file.ino, 93_002);
    let fences2: Vec<_> = [source2.ino, file2.ino]
        .into_iter()
        .map(|ino| {
            let attr = pg.get_attr(ino).unwrap();
            RetainedSourceFence {
                ino,
                ctime: attr.ctime,
                size: attr.size,
                content_epoch: attr.content_epoch,
            }
        })
        .collect();
    let restored2 = pg
        .local
        .restore_retained_entry(receipt2, dest.ino, b"restored2", b"stage2", &fences2)
        .unwrap();
    let restore_epoch2 = restored2.upload_epochs[&file2.ino];

    let overlay = pg.local_journal().local_overlay_conflicts().unwrap();
    let mut foreign_attr1 = pg.get_attr(file1.ino).unwrap();
    foreign_attr1.content_epoch = restore_epoch1 + 2;
    foreign_attr1.committed_content_epoch = foreign_attr1.content_epoch;
    foreign_attr1.size = 31;
    foreign_attr1.committed_size = 31;
    foreign_attr1.upload_state = UploadState::Ready;

    // An unrelated RemoveAttr must not grandfather live pending-restored file1 into
    // overwriting its INODES_TABLE attr from BASE_INODES_TABLE, while a foreign RemoveAttr
    // actually targeting pending-restored file2 still preserves file2 without forcing Ready.
    let foreign_batch = vec![
        MetaEvent::RemoveEntry {
            parent: ROOT_INO,
            name: b"unrelated".to_vec(),
        },
        MetaEvent::RemoveAttr { ino: unrelated.ino },
        MetaEvent::SetAttr {
            attr: foreign_attr1.clone(),
        },
        MetaEvent::RemoveAttr { ino: file2.ino },
        MetaEvent::RemoveRegularFileGraph { ino: file2.ino },
    ];
    apply_foreign_batch(&pg, &foreign_batch, &overlay, &HashSet::new()).unwrap();

    assert_eq!(
        pg.get_attr(file1.ino).unwrap().content_epoch,
        restore_epoch1,
        "unrelated RemoveAttr must not overwrite live pending-restored file1 before reconciliation"
    );
    assert_eq!(
        pg.local
            .get_base_attr(file1.ino)
            .unwrap()
            .unwrap()
            .content_epoch,
        foreign_attr1.content_epoch,
        "foreign base table still advances for file1"
    );
    let kept2 = pg.get_attr(file2.ino).unwrap();
    assert_eq!(kept2.content_epoch, restore_epoch2);
    assert_ne!(
        kept2.upload_state,
        UploadState::Ready,
        "foreign RemoveAttr targeting pending-restored file2 must keep its fresh unpromoted upload state"
    );
    assert_eq!(lookup_object_ids(&pg, file2.ino, 64).unwrap(), vec![93_002]);
}
