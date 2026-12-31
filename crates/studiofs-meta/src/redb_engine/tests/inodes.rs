#[test]
fn test_root_inode_exists() {
    let engine = temp_engine();
    let attr = engine.get_attr(ROOT_INO).unwrap();
    assert_eq!(attr.ino, ROOT_INO);
    assert_eq!(attr.kind, FileType::Directory);
    assert_eq!(attr.mode, 0o755);
}

#[test]
fn test_get_attrs_batch_returns_ordered_attrs() {
    let engine = temp_engine();
    let a = engine
        .create_file(ROOT_INO, b"a.txt", 1000, 1000, 0o644)
        .unwrap();
    let b = engine
        .create_file(ROOT_INO, b"b.txt", 1000, 1000, 0o644)
        .unwrap();

    let attrs = engine.get_attrs_batch(&[b.ino, a.ino]).unwrap();
    assert_eq!(attrs.len(), 2);
    assert_eq!(attrs[0].ino, b.ino);
    assert_eq!(attrs[1].ino, a.ino);
}

#[test]
fn test_get_attrs_batch_skips_missing_inodes() {
    let engine = temp_engine();
    let kept = engine
        .create_file(ROOT_INO, b"kept.txt", 1000, 1000, 0o644)
        .unwrap();
    let removed = engine
        .create_file(ROOT_INO, b"removed.txt", 1000, 1000, 0o644)
        .unwrap();
    engine.unlink(ROOT_INO, b"removed.txt").unwrap();

    let attrs = engine.get_attrs_batch(&[removed.ino, kept.ino]).unwrap();
    assert_eq!(attrs.len(), 1);
    assert_eq!(attrs[0].ino, kept.ino);
}

#[test]
fn test_next_inode_increments() {
    let engine = temp_engine();
    let ino1 = engine.next_inode().unwrap();
    let ino2 = engine.next_inode().unwrap();
    assert_eq!(ino2, ino1 + 1);
}

#[test]
fn test_object_ids_share_inode_allocation_stream() {
    let engine = temp_engine();

    let file = engine
        .create_file(ROOT_INO, b"stream.txt", 1000, 1000, 0o644)
        .unwrap();
    let object_ids = engine.next_object_ids(3).unwrap();
    let next_ino = engine.next_inode().unwrap();

    assert_eq!(object_ids, vec![file.ino + 1, file.ino + 2, file.ino + 3]);
    assert_eq!(next_ino, file.ino + 4);
    assert_eq!(
        engine.get_counter(counters::NEXT_OBJECT_ID).unwrap(),
        0,
        "legacy object counter must not drive new object allocations"
    );
}

#[test]
fn test_object_id_allocation_reports_hard_stream_overflow() {
    let engine = temp_engine();
    engine.set_counter(counters::NEXT_INODE, u64::MAX).unwrap();

    let error = engine
        .next_object_ids(1)
        .expect_err("object allocation must fail at the hard u64 stream limit");

    assert!(error.to_string().contains("object ID allocation overflow"));
}

#[test]
fn test_object_id_batch_respects_remaining_inode_stream_headroom() {
    let engine = temp_engine();
    engine
        .set_counter(counters::NEXT_INODE, u64::MAX - 3)
        .unwrap();

    assert_eq!(
        engine.next_object_ids(3).unwrap(),
        vec![u64::MAX - 3, u64::MAX - 2, u64::MAX - 1]
    );
    assert_eq!(engine.get_counter(counters::NEXT_INODE).unwrap(), u64::MAX);

    let error = engine
        .next_object_ids(1)
        .expect_err("no object ID may be allocated after the stream reaches MAX");
    assert!(error.to_string().contains("object ID allocation overflow"));
    assert_eq!(engine.get_counter(counters::NEXT_INODE).unwrap(), u64::MAX);

    engine
        .set_counter(counters::NEXT_INODE, u64::MAX - 2)
        .unwrap();
    let error = engine
        .next_object_ids(3)
        .expect_err("a batch extending past MAX must fail as a whole");
    assert!(error.to_string().contains("object ID allocation overflow"));
    assert_eq!(
        engine.get_counter(counters::NEXT_INODE).unwrap(),
        u64::MAX - 2
    );
}

#[test]
fn test_list_inode_attrs_ignores_sparse_next_inode_range() {
    let engine = temp_engine();
    let file = engine
        .create_file(ROOT_INO, b"sparse.txt", 1000, 1000, 0o644)
        .unwrap();
    engine.set_counter(counters::NEXT_INODE, 1_000_000).unwrap();

    let attrs = engine.list_inode_attrs().unwrap();
    let inos: std::collections::BTreeSet<_> = attrs.into_iter().map(|attr| attr.ino).collect();

    assert!(inos.contains(&ROOT_INO));
    assert!(inos.contains(&file.ino));
    assert_eq!(inos.len(), 2);
}

#[test]
fn test_list_inode_lifecycles_ignores_sparse_next_inode_range() {
    let engine = temp_engine();
    let file = engine
        .create_file(ROOT_INO, b"sparse-lifecycle.txt", 1000, 1000, 0o644)
        .unwrap();
    engine.set_counter(counters::NEXT_INODE, 1_000_000).unwrap();

    let lifecycles = engine.list_inode_lifecycles().unwrap();
    let inos: std::collections::BTreeSet<_> =
        lifecycles.into_iter().map(|record| record.ino).collect();

    assert!(inos.contains(&file.ino));
    assert_eq!(inos.len(), 1);
}

// === Architecture Tests ===

#[test]
fn test_detect_local_overlay_state() {
    let engine = temp_engine();

    let file = engine
        .create_file(ROOT_INO, b"draft.bin", 1000, 1000, 0o644)
        .unwrap();
    assert!(!engine.has_local_overlay_state().unwrap());

    let mut attr = engine.get_attr(file.ino).unwrap();
    attr.size = 4096;
    engine.set_attr(&attr).unwrap();
    engine
        .stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(11, 4096))
        .unwrap();
    assert!(engine.has_local_overlay_state().unwrap());

    assert!(
        engine
            .mark_regular_file_overlay_object_uploaded_if_matches(file.ino, 0, 11)
            .unwrap()
    );
    assert!(
        engine
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 0)
            .unwrap()
    );
    assert!(engine.has_local_overlay_state().unwrap());
}

#[test]
fn test_detect_local_overlay_state_for_attr_only_against_base() {
    let source = temp_engine();
    let base_file = source
        .create_file(ROOT_INO, b"base_attr.txt", 1000, 1000, 0o644)
        .unwrap();
    let snapshot = source.export_snapshot().unwrap();

    let engine = temp_engine();
    engine.import_snapshot(&snapshot).unwrap();
    assert!(!engine.has_local_overlay_state().unwrap());

    let mut attr = engine.get_attr(base_file.ino).unwrap();
    attr.mode = 0o600;
    engine.set_attr(&attr).unwrap();

    assert!(engine.has_local_overlay_state().unwrap());
}

#[test]
fn test_detect_overlay_attr_against_imported_base() {
    let source = temp_engine();
    let base_file = source
        .create_file(ROOT_INO, b"base.txt", 1000, 1000, 0o644)
        .unwrap();
    let snapshot = source.export_snapshot().unwrap();

    let engine = temp_engine();
    engine.import_snapshot(&snapshot).unwrap();
    assert!(engine.local_overlay_attr_inodes().unwrap().is_empty());

    let mut attr = engine.get_attr(base_file.ino).unwrap();
    attr.mode = 0o600;
    engine.set_attr(&attr).unwrap();

    let overlay = engine.local_overlay_attr_inodes().unwrap();
    assert!(overlay.contains(&base_file.ino));
}

#[test]
fn test_set_attr_accepts_fragmented_regular_file_base_graph() {
    let engine = temp_engine();
    let file = engine
        .create_file(ROOT_INO, b"fragmented-base-attr.txt", 1000, 1000, 0o644)
        .unwrap();

    let mut base_chunk = RegularFileChunkState::default();
    base_chunk.slices.insert(
        SliceId(0),
        SliceRecord {
            slice_id: SliceId(0),
            order: SliceOrder(0),
            range: SliceRange::new(0, 4096).unwrap(),
            payload: Some(PayloadRef::new_partial(41, 4096)),
            payload_state: PayloadRefState::Published,
        },
    );
    base_chunk.slices.insert(
        SliceId(1),
        SliceRecord {
            slice_id: SliceId(1),
            order: SliceOrder(1),
            range: SliceRange::new(4096, 8192).unwrap(),
            payload: Some(PayloadRef::new_partial(42, 4096)),
            payload_state: PayloadRefState::Published,
        },
    );
    base_chunk.refresh_fragmentation_metrics();
    set_regular_file_chunk_rows(&engine, file.ino, &[], &[(ChunkId(0), base_chunk)]);

    let mut attr = engine.get_attr(file.ino).unwrap();
    attr.mode = 0o600;
    engine
        .set_attr(&attr)
        .expect("set_attr should not synthesize a file slice graph for non-contiguous base rows");

    let loaded = engine.get_attr(file.ino).unwrap();
    assert_eq!(loaded.mode, 0o600);
}

#[test]
fn test_getattr_falls_back_to_base_when_no_local_overlay() {
    let engine = temp_engine();

    let base_attr = InodeAttr::new_file(42, ROOT_INO, 1000, 1000, 0o644);
    engine
        .apply_replica_events_to_base(&[crate::events::MetaEvent::SetAttr {
            attr: base_attr.clone(),
        }])
        .unwrap();

    let loaded = engine.get_attr(42).unwrap();
    assert_eq!(loaded.ino, 42);
    assert_eq!(loaded.mode, base_attr.mode);
}

#[test]
fn test_get_attr_does_not_decode_unrelated_regular_file_chunk_rows() {
    let engine = temp_engine();
    let target = engine
        .create_file(ROOT_INO, b"target.txt", 1000, 1000, 0o644)
        .unwrap();
    let unrelated_key = encode_regular_file_chunk_key(target.ino + 1, ChunkId(0));
    let invalid_chunk_state = [0xff];

    let txn = engine.begin_write_txn().unwrap();
    txn.open_table(REGULAR_FILE_OVERLAY_TABLE)
        .unwrap()
        .insert(unrelated_key.as_slice(), invalid_chunk_state.as_slice())
        .unwrap();
    txn.commit().unwrap();

    let loaded = engine
        .get_attr(target.ino)
        .expect("get_attr must not decode another inode's chunk rows");
    assert_eq!(loaded.ino, target.ino);
}

#[test]
fn test_get_attrs_batch_does_not_decode_unrelated_regular_file_chunk_rows() {
    let engine = temp_engine();
    let target = engine
        .create_file(ROOT_INO, b"target-batch.txt", 1000, 1000, 0o644)
        .unwrap();
    let unrelated_key = encode_regular_file_chunk_key(target.ino + 1, ChunkId(0));
    let invalid_chunk_state = [0xff];

    let txn = engine.begin_write_txn().unwrap();
    txn.open_table(REGULAR_FILE_OVERLAY_TABLE)
        .unwrap()
        .insert(unrelated_key.as_slice(), invalid_chunk_state.as_slice())
        .unwrap();
    txn.commit().unwrap();

    let attrs = engine
        .get_attrs_batch(&[target.ino])
        .expect("get_attrs_batch must not decode another inode's chunk rows");
    assert_eq!(attrs.len(), 1);
    assert_eq!(attrs[0].ino, target.ino);
}

#[test]
fn test_attr_overlay_short_circuits_malformed_chunk_overlay() {
    let source = temp_engine();
    let file = source
        .create_file(ROOT_INO, b"attr-overlay-before-chunks.txt", 1000, 1000, 0o644)
        .unwrap();
    let snapshot = source.export_snapshot().unwrap();

    let engine = temp_engine();
    engine.import_snapshot(&snapshot).unwrap();
    let mut attr = engine.get_attr(file.ino).unwrap();
    attr.mode = 0o600;
    engine.set_attr(&attr).unwrap();

    let invalid_chunk_key = encode_regular_file_chunk_key(file.ino, ChunkId(0));
    let invalid_chunk_state = [0xff];
    let txn = engine.begin_write_txn().unwrap();
    txn.open_table(REGULAR_FILE_OVERLAY_TABLE)
        .unwrap()
        .insert(invalid_chunk_key.as_slice(), invalid_chunk_state.as_slice())
        .unwrap();
    txn.commit().unwrap();

    assert_eq!(
        engine.get_attr(file.ino).unwrap().mode,
        0o600,
        "attr overlay should avoid decoding chunk overlay rows"
    );
    let attrs = engine
        .get_attrs_batch(&[file.ino])
        .expect("batch attr resolution should short-circuit chunk overlay decoding");
    assert_eq!(attrs.len(), 1);
    assert_eq!(attrs[0].mode, 0o600);
}

#[test]
fn test_get_attr_merged_in_write_txn_matches_read_get_attr() {
    let source = temp_engine();
    let base_file = source
        .create_file(ROOT_INO, b"base.txt", 1000, 1000, 0o644)
        .unwrap();
    let local_file = source
        .create_file(ROOT_INO, b"local.txt", 1000, 1000, 0o644)
        .unwrap();
    let snapshot = source.export_snapshot().unwrap();

    let engine = temp_engine();
    engine.import_snapshot(&snapshot).unwrap();

    let mut local_attr = engine.get_attr(local_file.ino).unwrap();
    local_attr.mode = 0o600;
    engine.set_attr(&local_attr).unwrap();

    let txn = engine.begin_write_txn().unwrap();
    let base_from_write = RedbMetaEngine::get_attr_merged_in_write_txn(&txn, base_file.ino).unwrap();
    let local_from_write =
        RedbMetaEngine::get_attr_merged_in_write_txn(&txn, local_file.ino).unwrap();
    txn.abort().unwrap();

    let base_from_read = engine.get_attr(base_file.ino).unwrap();
    let local_from_read = engine.get_attr(local_file.ino).unwrap();

    assert_eq!(base_from_write.ino, base_from_read.ino);
    assert_eq!(base_from_write.mode, base_from_read.mode);
    assert_eq!(local_from_write.ino, local_from_read.ino);
    assert_eq!(local_from_write.mode, local_from_read.mode);
}

#[test]
fn test_decr_counter() {
    let engine = temp_engine();
    engine.set_counter("test_space", 1000).unwrap();
    let v = engine.decr_counter("test_space", 300).unwrap();
    assert_eq!(v, 700);
    let v = engine.decr_counter("test_space", 700).unwrap();
    assert_eq!(v, 0);
    // Saturating subtraction — doesn't go below 0
    let v = engine.decr_counter("test_space", 1).unwrap();
    assert_eq!(v, 0);
}

#[test]
fn test_incr_counter_accumulates_from_zero() {
    let engine = temp_engine();

    let first = engine.incr_counter("test_hits", 3).unwrap();
    let second = engine.incr_counter("test_hits", 4).unwrap();

    assert_eq!(first, 3);
    assert_eq!(second, 7);
    assert_eq!(engine.get_counter("test_hits").unwrap(), 7);
}

#[test]
fn test_incr_counter_rejects_overflow_without_changing_persisted_value() {
    let engine = temp_engine();
    engine.set_counter("test_overflow", u64::MAX - 1).unwrap();

    assert_eq!(engine.incr_counter("test_overflow", 1).unwrap(), u64::MAX);
    assert_eq!(engine.get_counter("test_overflow").unwrap(), u64::MAX);
    assert_eq!(engine.incr_counter("test_overflow", 0).unwrap(), u64::MAX);
    assert_eq!(engine.get_counter("test_overflow").unwrap(), u64::MAX);

    let error = engine
        .incr_counter("test_overflow", 1)
        .expect_err("incrementing a saturated counter must fail");

    assert!(
        matches!(&error, MetaError::Storage(message) if message.contains("test_overflow") && message.contains("overflow")),
        "{error:?}"
    );
    assert_eq!(engine.get_counter("test_overflow").unwrap(), u64::MAX);

    engine.set_counter("test_multi_overflow", u64::MAX - 1).unwrap();
    let error = engine
        .incr_counter("test_multi_overflow", 2)
        .expect_err("an increment larger than the remaining headroom must fail");
    assert!(
        matches!(&error, MetaError::Storage(message) if message.contains("test_multi_overflow") && message.contains("overflow")),
        "{error:?}"
    );
    assert_eq!(
        engine.get_counter("test_multi_overflow").unwrap(),
        u64::MAX - 1
    );
}

#[test]
fn test_next_inode_rejects_overflow_after_last_valid_allocation() {
    let engine = temp_engine();
    engine.set_counter(counters::NEXT_INODE, u64::MAX - 1).unwrap();

    assert_eq!(engine.next_inode().unwrap(), u64::MAX - 1);
    assert_eq!(engine.get_counter(counters::NEXT_INODE).unwrap(), u64::MAX);

    let error = engine
        .next_inode()
        .expect_err("allocating when the next-inode counter is saturated must fail");

    assert!(
        matches!(&error, MetaError::Storage(message) if message.contains("inode allocation overflow")),
        "{error:?}"
    );
    assert_eq!(engine.get_counter(counters::NEXT_INODE).unwrap(), u64::MAX);
}

#[test]
fn test_decr_counter_unset() {
    let engine = temp_engine();
    // Decrementing an unset counter (defaults to 0) saturates at 0
    let v = engine.decr_counter("noexist", 42).unwrap();
    assert_eq!(v, 0);
}

thread_local! {
    pub(super) static ATTR_TABLE_OPENS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(super) static GRAPH_ROWS_DECODED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[test]
fn ordinary_attr_reads_preserve_precedence_order_and_deletion() {
    let source = temp_engine();
    let mut changed = source
        .create_file(ROOT_INO, b"changed", 1, 2, 0o644)
        .unwrap();
    let gone = source.create_file(ROOT_INO, b"gone", 1, 2, 0o644).unwrap();
    let engine = temp_engine();
    engine
        .import_snapshot(&source.export_snapshot().unwrap())
        .unwrap();
    changed.mode = 0o600;
    engine.set_attr(&changed).unwrap();
    engine.unlink(ROOT_INO, b"gone").unwrap();
    let local = engine.create_file(ROOT_INO, b"local", 1, 2, 0o640).unwrap();
    let base = InodeAttr::new_file(42, ROOT_INO, 1, 2, 0o444);
    engine
        .apply_replica_events_to_base(&[MetaEvent::SetAttr { attr: base.clone() }])
        .unwrap();
    assert!(matches!(engine.get_attr(gone.ino), Err(MetaError::InodeNotFound(i)) if i == gone.ino));
    let expected = vec![
        engine.get_attr(ROOT_INO).unwrap(),
        changed.clone(),
        local.clone(),
        base.clone(),
    ];
    for attr in &expected {
        assert_eq!(engine.get_attr(attr.ino).unwrap(), *attr);
    }
    assert_eq!(engine.list_inode_attrs().unwrap(), expected);
    assert_eq!(
        engine
            .get_attrs_batch(&[42, gone.ino, local.ino, 99, changed.ino, 42])
            .unwrap(),
        vec![base.clone(), local, changed, base]
    );
}

#[test]
fn ordinary_attr_reads_bound_clean_work_and_compare_nonempty_overlay() {
    let engine = temp_engine();
    let mut file = engine.create_file(ROOT_INO, b"file", 1, 2, 0o644).unwrap();
    file.size = 4096;
    engine.set_attr(&file).unwrap();
    engine
        .stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(11, 4096))
        .unwrap();
    assert!(
        engine
            .mark_regular_file_overlay_object_uploaded_if_matches(file.ino, 0, 11)
            .unwrap()
    );
    assert!(
        engine
            .publish_regular_file_overlay_to_base_if_matches(file.ino, 0)
            .unwrap()
    );
    let published = engine.get_attr(file.ino).unwrap();
    engine
        .apply_replica_events_to_base(&[MetaEvent::SetAttr {
            attr: published.clone(),
        }])
        .unwrap();
    let root = engine.get_attr(ROOT_INO).unwrap();
    GRAPH_ROWS_DECODED.set(0);
    ATTR_TABLE_OPENS.set(0);
    assert_eq!(
        engine.list_inode_attrs().unwrap(),
        [root.clone(), published.clone()]
    );
    let list = (GRAPH_ROWS_DECODED.replace(0), ATTR_TABLE_OPENS.replace(0));
    assert_eq!(engine.get_attr(file.ino).unwrap(), published);
    let point = (GRAPH_ROWS_DECODED.replace(0), ATTR_TABLE_OPENS.replace(0));
    assert_eq!(
        engine.get_attrs_batch(&[file.ino, ROOT_INO]).unwrap(),
        [published.clone(), root.clone()]
    );
    let batch = (GRAPH_ROWS_DECODED.replace(0), ATTR_TABLE_OPENS.replace(0));
    assert_eq!([list, point, batch], [(0, 3); 3]);

    engine
        .stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(12, 4096))
        .unwrap();
    assert!(engine.local_overlay_inodes().unwrap().contains(&file.ino));
    GRAPH_ROWS_DECODED.set(0);
    assert_eq!(
        engine.list_inode_attrs().unwrap(),
        [root, published.clone()]
    );
    assert_eq!(GRAPH_ROWS_DECODED.replace(0), 2);
    assert_eq!(engine.get_attr(file.ino).unwrap(), published);
    assert_eq!(engine.get_attrs_batch(&[file.ino]).unwrap(), [published]);
}

#[test]
fn ordinary_attr_reads_stream_mirrored_checkpoint() {
    let source = temp_engine();
    let mut inos = Vec::new();
    for id in 1..=3 {
        let file = source
            .create_file(ROOT_INO, format!("file-{id}").as_bytes(), 0, 0, 0o644)
            .unwrap();
        source
            .stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(id, 4096))
            .unwrap();
        assert!(
            source
                .mark_regular_file_overlay_object_uploaded_if_matches(file.ino, 0, id)
                .unwrap()
        );
        assert!(
            source
                .publish_regular_file_overlay_to_base_if_matches(file.ino, 0)
                .unwrap()
        );
        inos.push(file.ino);
    }
    let checkpoint = source
        .begin_serving_checkpoint_snapshot()
        .unwrap()
        .export_serving_checkpoint()
        .unwrap();
    let engine = temp_engine();
    engine.import_serving_checkpoint(&checkpoint).unwrap();
    let expected = engine.list_inode_attrs().unwrap();
    assert_eq!(expected.len(), 4);
    assert!(engine.local_overlay_inodes().unwrap().is_empty());
    GRAPH_ROWS_DECODED.set(0);
    assert_eq!(engine.get_attr(inos[0]).unwrap(), expected[1]);
    let point = GRAPH_ROWS_DECODED.replace(0);
    assert_eq!(
        engine.get_attrs_batch(&[inos[2], inos[0]]).unwrap(),
        [expected[3].clone(), expected[1].clone()]
    );
    let batch = GRAPH_ROWS_DECODED.replace(0);
    assert_eq!(engine.list_inode_attrs().unwrap(), expected);
    assert_eq!((point, batch, GRAPH_ROWS_DECODED.replace(0)), (1, 2, 3));
}

#[test]
fn ordinary_attr_reads_seek_sparse_overlay_inodes() {
    let engine = temp_engine();
    let mut expected = Vec::new();
    for id in 1..=8 {
        let file = engine
            .create_file(ROOT_INO, format!("sparse-{id}").as_bytes(), 0, 0, 0o644)
            .unwrap();
        engine
            .stage_payload_slice(file.ino, 0, &PayloadRef::new_partial(id, 4096))
            .unwrap();
        assert!(
            engine
                .mark_regular_file_overlay_object_uploaded_if_matches(file.ino, 0, id)
                .unwrap()
        );
        assert!(
            engine
                .publish_regular_file_overlay_to_base_if_matches(file.ino, 0)
                .unwrap()
        );
        expected.push(engine.get_attr(file.ino).unwrap());
    }
    let target = expected[3].ino;
    engine
        .stage_payload_slice(target, 0, &PayloadRef::new_partial(42, 4096))
        .unwrap();
    assert_eq!(
        engine.local_overlay_inodes().unwrap(),
        HashSet::from([target])
    );
    expected.insert(0, engine.get_attr(ROOT_INO).unwrap());
    GRAPH_ROWS_DECODED.set(0);
    assert_eq!(engine.list_inode_attrs().unwrap(), expected);
    assert_eq!(GRAPH_ROWS_DECODED.replace(0), 2);
}

#[test]
fn ordinary_attr_reads_match_full_divergence_in_key_order() {
    let engine = temp_engine();
    let chunk = |id, object| {
        let mut state = RegularFileChunkState::default();
        state.insert_slice(SliceRecord::new(
            SliceId(id),
            SliceOrder(id),
            SliceRange::new(0, 4096).unwrap(),
            PayloadRef::new_partial(object, 4096),
        ));
        state
    };
    // Chunk 256 sorts before chunk 1 in the persisted little-endian byte order.
    let first = (ChunkId(256), chunk(1, 11));
    let second = (ChunkId(1), chunk(2, 12));
    let both = [first.clone(), second.clone()];
    let mut inos = Vec::new();
    for (name, overlay, base) in [
        ("base-only", vec![], both.to_vec()),
        (
            "same-data",
            vec![(ChunkId(256), chunk(7, 11)), second.clone()],
            both.to_vec(),
        ),
        ("before", vec![second.clone()], both.to_vec()),
        ("after", vec![first.clone()], both.to_vec()),
        ("extra", both.to_vec(), vec![second.clone()]),
        (
            "changed",
            vec![(ChunkId(256), chunk(1, 13)), second.clone()],
            both.to_vec(),
        ),
        ("overlay-only", both.to_vec(), vec![]),
    ] {
        let file = engine
            .create_file(ROOT_INO, name.as_bytes(), 0, 0, 0o644)
            .unwrap();
        set_regular_file_chunk_rows(&engine, file.ino, &overlay, &base);
        inos.push(file.ino);
    }
    let expected = engine.local_overlay_inodes().unwrap();
    assert_eq!(expected, inos[2..].iter().copied().collect());
    let txn = engine.begin_read_txn().unwrap();
    let graphs = super::chunk_state::AttrGraphs::open(&txn).unwrap();
    assert_eq!(graphs.divergent_inodes().unwrap(), expected);
    for ino in inos {
        assert_eq!(graphs.differs(ino).unwrap(), expected.contains(&ino));
    }
}
