{
    use studiofs_vfs::vfs::demand::shared::{RangeKey, controller::Controller};
    m.sync_metadata().unwrap();
    let ino = m.lookup(parent, b"b").unwrap().ino;
    let volume = Uuid::parse_str(&fmt.uuid).unwrap();
    let _entered = rt.enter();
    let v = StudioVfs::new(
        m.clone(),
        &cfg,
        tmp.path().join("read-cache").to_str().unwrap(),
        64 << 20,
        32 << 20,
        VfsConfigRaw::default().validate().unwrap(),
    )
    .unwrap();
    let reporter = v.enable_local_demand().share(volume).unwrap();
    let pg;
    let mut task = None;
    let mut controller = if source == "STUDIOFS_TEST_PG_DSN" {
        let (client, conn) = rt
            .block_on(tokio_postgres::connect(&url(source), tokio_postgres::NoTls))
            .unwrap();
        pg = client;
        task = Some(rt.spawn(conn));
        Controller::Postgres(&pg)
    } else {
        Controller::Valkey(
            rt.block_on(
                redis::Client::open(url(source))
                    .unwrap()
                    .get_multiplexed_async_connection(),
            )
            .unwrap(),
        )
    };
    rt.block_on(controller.initialize()).unwrap();
    let key = RangeKey::Read {
        ino,
        object: oid,
        file: 1001,
        payload: 1001,
        len: 3187,
    };
    for _ in 0..3 {
        let mut buf = vec![0; 3187];
        assert_eq!(rt.block_on(v.read_into(ino, 1001, &mut buf)).unwrap(), 3187);
        assert_eq!(buf, data[1001..4188]);
        assert_eq!(
            rt.block_on(store.get_payload_range_by_key_with_stats(&object.key, 0..65536))
                .unwrap()
                .0
                .as_ref(),
            data.as_slice()
        );
    }
    rt.block_on(controller.publish(reporter)).unwrap();
    assert!(
        rt.block_on(controller.read(volume))
            .unwrap()
            .sample(key)
            .is_none()
    );
    let reader = v
        .open_file(ino, studiofs_vfs::OpenFlags::RDONLY, false)
        .unwrap();
    let read = || {
        let mut buf = vec![0; 3187];
        let start = std::time::Instant::now();
        assert_eq!(
            rt.block_on(v.read_into_fh(reader, ino, 1001, &mut buf))
                .unwrap(),
            3187
        );
        assert_eq!(buf, data[1001..4188]);
        eprintln!("{source} read elapsed {:?}", start.elapsed());
    };
    for repeats in 0..2 {
        read();
        rt.block_on(controller.publish(reporter)).unwrap();
        assert_eq!(
            rt.block_on(controller.read(volume))
                .unwrap()
                .sample(key)
                .unwrap()
                .score,
            repeats
        );
        rt.block_on(second.cycle_with_demand(&mut controller))
            .unwrap();
        assert!(next.sample(TierTarget::Volume).unwrap() == stable);
    }
    next.compare_and_set(
        &stable,
        TierChange::HotQuota(std::num::NonZeroU64::new(9 * size)),
    )
    .unwrap();
    let token = next
        .compare_and_set(&next.sample(TierTarget::Volume).unwrap(), TierChange::Claim)
        .unwrap()
        .claimed
        .unwrap();
    let third = Worker { token, ..second };
    let owner = next.sample(file.clone()).unwrap();
    assert!(next.published_range(&owner, oid, 1001, 1001, 3187).unwrap());
    for (id, file, payload, len) in [
        (oid + 2, 1001, 1001, 3187),
        (oid, 1001, 0, 3187),
        (oid, 1000, 1001, 3187),
        (oid, u64::MAX, 0, 1),
        (oid, 0, 0, 0),
        (oid, 0, 0, 65537),
    ] {
        assert!(
            !next
                .published_range(&owner, id, file, payload, len)
                .unwrap()
        );
    }
    rt.block_on(third.cycle_with_demand(&mut controller))
        .unwrap();
    assert_eq!(
        next.sample(TierTarget::Volume)
            .unwrap()
            .pending()
            .map(|r| r.object),
        Some(oid)
    );
    let pending = next.sample(TierTarget::Volume).unwrap();
    assert!(matches!(
        pending.pending().unwrap().operation,
        studiofs_meta::tier::TierOperation::Recall {
            previous: 0,
            selected: true
        }
    ));
    assert!(
        rt.block_on(
            Worker {
                store: &unavailable,
                port: next,
                token,
                capabilities: third.capabilities.clone()
            }
            .cycle()
        )
        .is_err()
    );
    assert!(next.sample(TierTarget::Volume).unwrap() == pending);
    next.release_coordinator().unwrap();
    m.sync_metadata().unwrap();
    assert!(port.acquire_coordinator().unwrap());
    let claim = port
        .compare_and_set(&port.sample(TierTarget::Volume).unwrap(), TierChange::Claim)
        .unwrap()
        .claimed
        .unwrap();
    assert!(rt.block_on(third.cycle()).is_err());
    let fourth = Worker {
        port,
        token: claim,
        ..third
    };
    let reserved = rt.block_on(fourth.cycle()).unwrap();
    assert_eq!(
        (reserved.pending, reserved.hot, reserved.remote),
        (size, 8 * size, size)
    );
    let ready = settle(&fourth);
    assert_eq!(
        (ready.hot, ready.remote, ready.pending, ready.unknown),
        (9 * size, size, 0, 0)
    );
    let check = || {
        let seen = rt.block_on(adapter.observe(&object)).unwrap();
        assert_eq!(seen.selected, Ok(true));
        assert_eq!(seen.placement, Placement::Transitioned);
        let RestoreState::Temporary(until) = seen.restore else {
            panic!("expected temporary return")
        };
        assert_eq!(
            rt.block_on(adapter.observe(&fixture[2])).unwrap().restore,
            RestoreState::Absent
        );
        assert_eq!(
            rt.block_on(store.get_payload_range_by_key_with_stats(&object.key, 0..65536))
                .unwrap()
                .0
                .as_ref(),
            data.as_slice()
        );
        assert_eq!(
            rt.block_on(store.get_payload_range_by_key_with_stats(&object.key, 1001..4188))
                .unwrap()
                .0
                .as_ref(),
            &data[1001..4188]
        );
        until
    };
    let old = check();
    read();
    rt.block_on(controller.publish(reporter)).unwrap();
    rt.block_on(fourth.cycle_with_demand(&mut controller))
        .unwrap();
    assert_eq!(
        port.sample(TierTarget::Volume)
            .unwrap()
            .pending()
            .unwrap()
            .object,
        oid
    );
    let renewed = settle(&fourth);
    let later = check();
    assert!(later > old);
    eprintln!("{source} pending={reserved:?} renewed={renewed:?} deadlines={old:?} -> {later:?}");
    rt.block_on(fourth.cycle_with_demand(&mut controller))
        .unwrap();
    assert!(port.sample(TierTarget::Volume).unwrap().pending().is_none());
    // A late explicit hot edit withdraws selection without discarding the
    // already active temporary return or duplicating the POST.
    port.compare_and_set(
        &port.sample(file.clone()).unwrap(),
        TierChange::Set(studiofs_meta::tier::TierChoice::Hot),
    )
    .unwrap();
    let protected = settle(&fourth);
    assert_eq!(protected.hot, 9 * size);
    let seen = rt.block_on(adapter.observe(&object)).unwrap();
    assert_eq!(seen.selected, Ok(false));
    assert_eq!(seen.restore, RestoreState::Temporary(later));
    // Crash directly after reservation. An absent header cannot prove if
    // the POST ran. Keep the charge, never replay, free the volume slot.
    port.compare_and_set(
        &port.sample(TierTarget::Volume).unwrap(),
        TierChange::HotQuota(std::num::NonZeroU64::new(10 * size)),
    )
    .unwrap();
    let token = port
        .compare_and_set(&port.sample(TierTarget::Volume).unwrap(), TierChange::Claim)
        .unwrap()
        .claimed
        .unwrap();
    let last = Worker { token, ..fourth };
    // There is room for one more object. Maintenance reads and one
    // foreground pass on the other archive must leave it cold.
    let other = m.lookup(parent, b"d").unwrap().ino;
    let other_reader = v
        .open_file(other, studiofs_vfs::OpenFlags::RDONLY, false)
        .unwrap();
    let mut out = [0u8; 3187];
    for _ in 0..3 {
        assert_eq!(
            rt.block_on(v.read_into(other, 1001, &mut out)).unwrap(),
            3187
        );
        assert_eq!(out.as_slice(), &data[1001..4188]);
    }
    assert_eq!(
        rt.block_on(v.read_into_fh(other_reader, other, 1001, &mut out))
            .unwrap(),
        3187
    );
    assert_eq!(out.as_slice(), &data[1001..4188]);
    rt.block_on(controller.publish(reporter)).unwrap();
    let once = RangeKey::Read {
        ino: other,
        object: oid + 2,
        file: 1001,
        payload: 1001,
        len: 3187,
    };
    assert_eq!(
        rt.block_on(controller.read(volume))
            .unwrap()
            .sample(once)
            .unwrap()
            .score,
        0
    );
    let spare = rt
        .block_on(last.cycle_with_demand(&mut controller))
        .unwrap();
    assert_eq!(spare.decision, Decision::RecallRoom(size));
    assert!(port.sample(TierTarget::Volume).unwrap().pending().is_none());
    rt.block_on(v.release_fh(other_reader)).unwrap();
    let before = port.sample(TierTarget::Volume).unwrap();
    let receipt = before
        .receipts()
        .iter()
        .find(|r| r.object == oid + 2)
        .unwrap()
        .clone();
    let mut forged = receipt.clone();
    forged.digest[0] ^= 1;
    assert!(
        port.compare_and_set(&before, TierChange::Recall(token, Box::new(forged), 0))
            .is_err()
    );
    port.compare_and_set(&before, TierChange::Recall(token, Box::new(receipt), 0))
        .unwrap();
    let interrupted = rt.block_on(last.cycle()).unwrap();
    assert_eq!(interrupted.pending, size);
    assert!(
        port.sample(TierTarget::Volume).unwrap().pending().is_none(),
        "unconfirmed recall monopolized the slot"
    );
    let parked = rt.block_on(last.cycle()).unwrap();
    assert_eq!(
        (parked.pending, parked.hot, parked.remote, parked.decision),
        (size, 9 * size, 0, Decision::Hold)
    );
    assert_eq!(
        rt.block_on(adapter.observe(&fixture[2])).unwrap().restore,
        RestoreState::Absent
    );
    port.release_coordinator().unwrap();

    rt.block_on(v.release_fh(reader)).unwrap();
    rt.block_on(v.shutdown(Duration::from_secs(5))).unwrap();
    if let Some(t) = task {
        t.abort();
        let _ = rt.block_on(t);
    }
}
