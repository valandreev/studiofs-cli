use studiofs_meta::contract_harness::ContractCoreFixture;
use studiofs_meta::engine::{MetaEngineCore, MetaFsOps, MetaXattr};
use studiofs_meta::tier::{TierChange, TierChoice, TierError, TierTarget};
use studiofs_meta::types::ROOT_INO;

// Last counter of namespace zero, outside every shared allocator grant.
const CONTROL_INO: u64 = (1 << 39) - 1;

#[test]
fn tier_policy_rejects_control_address_occupied_by_a_legacy_inode() {
    let f = ContractCoreFixture::new("tier-collision").unwrap();
    let m = f.meta();
    m.create_file_with_ino(CONTROL_INO, ROOT_INO, b"legacy", 0, 0, 0o644)
        .unwrap();
    let t = m.tier_policy_store().unwrap();
    assert!(matches!(
        t.sample(TierTarget::Volume),
        Err(TierError::Unsupported)
    ));
    m.set_xattr(CONTROL_INO, b"user.note", b"ok", 0).unwrap();
    m.create_file(ROOT_INO, b"ordinary", 0, 0, 0o644).unwrap();
}

#[test]
fn tier_policy_control_record_cannot_be_mutated_through_xattrs() {
    let f = ContractCoreFixture::new("tier-policy").unwrap();
    let meta = f.meta();
    let dir = meta.create_dir(ROOT_INO, b"dir", 1, 1, 0o755).unwrap();
    let name = format!("system.studiofs.tier.{}", dir.ino);
    meta.apply_replica_events_to_base(&[studiofs_meta::MetaEvent::SetXattr {
        ino: CONTROL_INO,
        name: name.as_bytes().to_vec(),
        value: vec![99],
        flags: 0,
    }])
    .unwrap();
    assert!(meta.list_xattrs(CONTROL_INO).unwrap().is_empty());
    assert!(
        meta.set_xattr(CONTROL_INO, name.as_bytes(), b"forged", 0)
            .is_err()
    );
    assert!(
        meta.get_xattr(CONTROL_INO, name.as_bytes())
            .unwrap()
            .is_none()
    );
}

#[test]
fn tier_policy_inherits_once_and_fences_aliases_and_replay() {
    let mut f = ContractCoreFixture::new("inherit").unwrap();
    let m = f.meta();
    let t = m.tier_policy_store().unwrap();
    let dir = m.create_dir(ROOT_INO, b"d", 0, 0, 0o755).unwrap().ino;
    let d = TierTarget::entry(ROOT_INO, b"d", dir);
    let v = t.sample(TierTarget::Volume).unwrap();
    t.compare_and_set(&v, TierChange::Configure(Some("archive".into())))
        .unwrap();
    assert!(matches!(
        t.compare_and_set(&v, TierChange::Claim),
        Err(TierError::Stale)
    ));
    let initial = t.sample(d.clone()).unwrap();
    t.compare_and_set(
        &initial,
        TierChange::Set(TierChoice::Cold("archive".into())),
    )
    .unwrap();
    let child = m.create_dir(dir, b"nested", 0, 0, 0o755).unwrap();
    let file = m.create_file(child.ino, b"f", 0, 0, 0o644).unwrap();
    let fkey = TierTarget::entry(child.ino, b"f", file.ino);
    let sample = t.sample(fkey.clone()).unwrap();
    assert_eq!(sample.choice(), Some(&TierChoice::Cold("archive".into())));
    assert!(!sample.explicit());
    assert!(!sample.published());
    t.compare_and_set(
        &t.sample(d.clone()).unwrap(),
        TierChange::Set(TierChoice::Hot),
    )
    .unwrap();
    assert_eq!(t.sample(fkey.clone()).unwrap().choice(), sample.choice());
    m.link(file.ino, dir, b"alias").unwrap();
    m.rename(child.ino, b"f", dir, b"moved").unwrap();
    assert!(
        t.compare_and_set(&sample, TierChange::Set(TierChoice::Hot))
            .is_err()
    );
    let alias = TierTarget::entry(dir, b"alias", file.ino);
    let moved = TierTarget::entry(dir, b"moved", file.ino);
    t.compare_and_set(&t.sample(alias).unwrap(), TierChange::Set(TierChoice::Hot))
        .unwrap();
    let hot = t.sample(moved).unwrap();
    assert!(hot.explicit());
    assert_eq!(hot.choice(), Some(&TierChoice::Hot));
    assert!(matches!(
        t.compare_and_set(
            &hot,
            TierChange::Recursive(TierChoice::Cold("archive".into()))
        ),
        Err(TierError::Protected)
    ));
    let checkpoint = m.export_serving_checkpoint_bytes().unwrap();
    let copy = ContractCoreFixture::new_with_format_info("copy", f.format_info().clone()).unwrap();
    copy.meta()
        .import_serving_checkpoint_bytes(&checkpoint)
        .unwrap();
    assert_eq!(
        copy.meta()
            .tier_policy_store()
            .unwrap()
            .sample(d.clone())
            .unwrap()
            .choice(),
        Some(&TierChoice::Hot)
    );
    drop(m);
    assert_eq!(
        f.reopen_meta()
            .unwrap()
            .tier_policy_store()
            .unwrap()
            .sample(d)
            .unwrap()
            .choice(),
        Some(&TierChoice::Hot)
    );
}

#[test]
fn tier_policy_unknown_encoding_blocks_only_tiering() {
    let f = ContractCoreFixture::new("unknown").unwrap();
    let m = f.meta();
    m.apply_replica_events_to_base(&[studiofs_meta::MetaEvent::SetXattr {
        ino: CONTROL_INO,
        name: b"system.studiofs.tier.0".to_vec(),
        value: vec![2],
        flags: 0,
    }])
    .unwrap();
    let t = m.tier_policy_store().unwrap();
    assert!(matches!(
        t.sample(TierTarget::Volume),
        Err(TierError::Unsupported)
    ));
    let d = m.create_dir(ROOT_INO, b"ordinary", 0, 0, 0o755).unwrap();
    m.set_xattr(d.ino, b"user.unrelated", b"ok", 0).unwrap();
    m.rename(ROOT_INO, b"ordinary", ROOT_INO, b"still-works")
        .unwrap();
    assert!(matches!(
        t.sample(TierTarget::Root),
        Err(TierError::Unsupported)
    ));
}

#[test]
fn tier_policy_only_settled_epochs_pass_fence() {
    use studiofs_meta::engine::MetaInodes;
    let f = ContractCoreFixture::new("generation").unwrap();
    let m = f.meta();
    let t = m.tier_policy_store().unwrap();
    t.compare_and_set(
        &t.sample(TierTarget::Volume).unwrap(),
        TierChange::Configure(Some("archive".into())),
    )
    .unwrap();
    let token = t
        .compare_and_set(&t.sample(TierTarget::Volume).unwrap(), TierChange::Claim)
        .unwrap()
        .claimed
        .unwrap();
    let mut file = m.create_file(ROOT_INO, b"f", 0, 0, 0o644).unwrap();
    let key = TierTarget::entry(ROOT_INO, b"f", file.ino);
    let draft = t.sample(key.clone()).unwrap();
    assert!(
        t.validate(&draft, token).is_err(),
        "draft must not pass a generation fence"
    );
    file.content_epoch = 1;
    file.committed_content_epoch = 1;
    m.set_attr(&file).unwrap();
    let published = t.sample(key.clone()).unwrap();
    assert_eq!(published.published_epoch(), Some(1));
    t.validate(&published, token).unwrap();
    file.content_epoch = 2;
    m.set_attr(&file).unwrap();
    assert!(t.validate(&published, token).is_err());
    assert!(t.validate(&t.sample(key).unwrap(), token).is_err());
}

#[test]
fn tier_policy_never_transfers_on_inode_recreation() {
    let f = ContractCoreFixture::new("replacement").unwrap();
    let m = f.meta();
    let t = m.tier_policy_store().unwrap();
    let file = m.create_file(ROOT_INO, b"name", 0, 0, 0o644).unwrap();
    let key = TierTarget::entry(ROOT_INO, b"name", file.ino);
    t.compare_and_set(
        &t.sample(key.clone()).unwrap(),
        TierChange::Set(TierChoice::Hot),
    )
    .unwrap();
    m.unlink(ROOT_INO, b"name").unwrap();
    m.create_file_with_ino(file.ino, ROOT_INO, b"name", 0, 0, 0o644)
        .unwrap();
    assert_ne!(t.sample(key).unwrap().choice(), Some(&TierChoice::Hot));
}

#[test]
fn tier_policy_overwrite_keeps_incoming_identity_and_reset_clears_protection() {
    let f = ContractCoreFixture::new("overwrite").unwrap();
    let m = f.meta();
    let t = m.tier_policy_store().unwrap();
    let v = t.sample(TierTarget::Volume).unwrap();
    assert!(matches!(
        t.compare_and_set(&v, TierChange::Configure(Some("invalid/mapping".into()))),
        Err(TierError::Unsupported)
    ));
    let incoming = m.create_file(ROOT_INO, b"src", 0, 0, 0o644).unwrap();
    let old = m.create_file(ROOT_INO, b"dst", 0, 0, 0o644).unwrap();
    let stale = t
        .sample(TierTarget::entry(ROOT_INO, b"dst", old.ino))
        .unwrap();
    let src = t
        .sample(TierTarget::entry(ROOT_INO, b"src", incoming.ino))
        .unwrap();
    t.compare_and_set(&src, TierChange::Set(TierChoice::Hot))
        .unwrap();
    m.rename(ROOT_INO, b"src", ROOT_INO, b"dst").unwrap();
    assert!(matches!(
        t.compare_and_set(&stale, TierChange::Set(TierChoice::Default)),
        Err(TierError::Stale)
    ));
    let key = TierTarget::entry(ROOT_INO, b"dst", incoming.ino);
    let selected = t.sample(key.clone()).unwrap();
    assert_eq!(selected.choice(), Some(&TierChoice::Hot));
    t.compare_and_set(&selected, TierChange::Set(TierChoice::Default))
        .unwrap();
    let reset = t.sample(key).unwrap();
    assert!(!reset.explicit());
    assert_eq!(reset.choice(), Some(&TierChoice::Default));
    t.compare_and_set(&reset, TierChange::Recursive(TierChoice::Hot))
        .unwrap();
}

#[test]
fn tier_policy_first_scratch_promotion_inherits_tracked_parent() {
    use std::collections::HashSet;
    use studiofs_meta::schema::InodeAttr;
    for rename in [true, false] {
        let f = ContractCoreFixture::new("promoted").unwrap();
        let m = f.meta();
        let t = m.tier_policy_store().unwrap();
        let dir = m.create_dir(ROOT_INO, b"tracked", 0, 0, 0o755).unwrap();
        let parent = TierTarget::entry(ROOT_INO, b"tracked", dir.ino);
        t.compare_and_set(&t.sample(parent).unwrap(), TierChange::Set(TierChoice::Hot))
            .unwrap();
        let from = if rename { ROOT_INO } else { dir.ino };
        let s = InodeAttr::new_dir(701, from, 0, 0, 0o755);
        m.create_scratch_entry(from, b"dir", &s).unwrap();
        m.create_scratch_entry(
            s.ino,
            b"file",
            &InodeAttr::new_file(702, s.ino, 0, 0, 0o644),
        )
        .unwrap();
        let frozen = HashSet::from([701, 702]);
        if rename {
            m.promote_scratch_entry((from, b"dir"), (dir.ino, b"dir"), 701, &frozen, false)
                .unwrap();
        } else {
            m.promote_scratch_in_place(from, b"dir", 701, &frozen, &HashSet::new(), Some("writer"))
                .unwrap();
        }
        for target in [
            TierTarget::entry(dir.ino, b"dir", 701),
            TierTarget::entry(701, b"file", 702),
        ] {
            let row = t.sample(target).unwrap();
            assert_eq!(row.choice(), Some(&TierChoice::Hot));
            assert!(!row.explicit());
        }
    }
}

#[test]
fn published_tier_objects_are_generation_bound_unique_and_bounded() {
    use studiofs_meta::{MetaEvent, engine::MetaInodes, schema::*};
    let f = ContractCoreFixture::new("objects").unwrap();
    let m = f.meta();
    let t = m.tier_policy_store().unwrap();
    let mut a = m.create_file(ROOT_INO, b"f", 0, 0, 0o644).unwrap();
    let target = TierTarget::entry(ROOT_INO, b"f", a.ino);
    assert!(
        t.published_objects(&t.sample(target.clone()).unwrap(), 8)
            .is_err()
    );
    let slices = [11, 12, 11]
        .into_iter()
        .enumerate()
        .map(|(i, id)| {
            let pos = i as u32 * 4;
            SliceRecord {
                slice_id: SliceId(i as u64 + 1),
                order: SliceOrder(i as u64 + 1),
                range: SliceRange::new(pos, pos + 4).unwrap(),
                payload: Some(PayloadRef::new_full(id, 4)),
                payload_state: PayloadRefState::Published,
            }
        })
        .collect();
    a.size = 12;
    a.committed_size = 12;
    a.content_epoch = 1;
    a.committed_content_epoch = 1;
    m.apply_replica_events_to_base(&[MetaEvent::PublishRegularFileBaseSlices {
        ino: a.ino,
        chunk_slices: vec![(ChunkId(0), slices)],
    }])
    .unwrap();
    m.set_attr(&a).unwrap();
    let sample = t.sample(target).unwrap();
    assert_eq!(t.published_objects(&sample, 2).unwrap(), vec![11, 12]);
    assert!(t.published_objects(&sample, 1).is_err());
    a.content_epoch += 1;
    m.set_attr(&a).unwrap();
    assert!(matches!(
        t.published_objects(&sample, 2),
        Err(TierError::Stale)
    ));
}

#[test]
fn tier_policy_replay_preserves_nonzero_logical_usage_and_unlink() {
    use studiofs_meta::{MetaEvent, engine::MetaInodes};
    let writer = ContractCoreFixture::new("tier-writer").unwrap();
    let m = writer.meta();
    let t = m.tier_policy_store().unwrap();
    t.compare_and_set(
        &t.sample(TierTarget::Volume).unwrap(),
        TierChange::Configure(Some("archive".into())),
    )
    .unwrap();
    let events = m
        .read_events_range(0, u64::MAX)
        .unwrap()
        .into_iter()
        .filter(|e| matches!(e, MetaEvent::SetXattr { .. }))
        .collect::<Vec<_>>();
    let reader = ContractCoreFixture::new("tier-reader").unwrap();
    let peer = reader.meta();
    let mut attr = peer.create_file(ROOT_INO, b"payload", 0, 0, 0o644).unwrap();
    attr.size = 123;
    peer.set_attr(&attr).unwrap();
    let usage = || peer.logical_usage(&Default::default()).unwrap();
    assert_eq!(usage(), 123);
    peer.apply_replica_events_to_base(&events).unwrap();
    assert_eq!(usage(), 123);
    peer.unlink(ROOT_INO, b"payload").unwrap();
    assert_eq!(usage(), 0);
    assert!(matches!(
        events.as_slice(),
        [MetaEvent::SetXattr {
            ino: CONTROL_INO,
            ..
        }]
    ));
}

#[test]
fn inactive_target_volume_encoding_is_strict_and_preserves_mapping() {
    use studiofs_meta::MetaEvent;
    let f = ContractCoreFixture::new("target-wire").unwrap();
    let m = f.meta();
    let store = m.tier_policy_store().unwrap();
    let load = |value| {
        m.apply_replica_events_to_base(&[MetaEvent::SetXattr {
            ino: CONTROL_INO,
            name: b"system.studiofs.tier.0".to_vec(),
            value,
            flags: 0,
        }])
        .unwrap();
        store.sample(TierTarget::Volume)
    };
    // v1 record, revision 1, no selection, mapping "a", no fence or head.
    let old = vec![1, 1, 0, 0, 1, 1, b'a', 0, 0];
    assert_eq!(load(old.clone()).unwrap().mapping(), Some("a"));
    let mut new = vec![2];
    new.extend(42u64.to_le_bytes());
    new.extend(&old[1..]);
    assert_eq!(load(new.clone()).unwrap().mapping(), Some("a"));
    for invalid in [new[..8].to_vec(), vec![3], [new.as_slice(), &[0]].concat()] {
        assert!(matches!(load(invalid), Err(TierError::Unsupported)));
    }
    new[1..9].fill(0);
    assert!(matches!(load(new), Err(TierError::Unsupported)));
}

#[test]
fn pending_tier_record_survives_configuration_changes() {
    let f = ContractCoreFixture::new("intent").unwrap();
    let m = f.meta();
    let t = m.tier_policy_store().unwrap();
    let mut value = vec![3];
    // One bounded operation followed by the unchanged v1 policy body.
    value.extend(
        postcard::to_stdvec(&(
            [1u8; 16], 77u64, 8u64, 9u64, 3u64, 2u64, 728u64, [2u8; 32], [3u8; 32], 0u8,
        ))
        .unwrap(),
    );
    value.extend([1, 1, 0, 0, 0, 0, 0]);
    let key = b"system.studiofs.tier.0";
    m.apply_replica_events_to_base(&[studiofs_meta::MetaEvent::SetXattr {
        ino: CONTROL_INO,
        name: key.to_vec(),
        value: value.clone(),
        flags: 0,
    }])
    .unwrap();
    let v = t.sample(TierTarget::Volume).unwrap();
    t.compare_and_set(&v, TierChange::Configure(Some("archive".into())))
        .unwrap();
    assert!(m.get_xattr(CONTROL_INO, key).unwrap().is_none());
    let next = t.sample(TierTarget::Volume).unwrap();
    assert_eq!(next.pending().unwrap().id, [1; 16]);
    assert_eq!(next.pending(), v.pending());
}

#[test]
fn symbolic_policy_never_enables_provider_and_attestation_survives_checkpoint() {
    let f = ContractCoreFixture::new("provider-enable").unwrap();
    let m = f.meta();
    let t = m.tier_policy_store().unwrap();
    let apply = |change| t.compare_and_set(&t.sample(TierTarget::Volume).unwrap(), change);
    assert!(!t.configured().unwrap());
    apply(TierChange::Configure(Some("ARCH".into()))).unwrap();
    apply(TierChange::HotQuota(std::num::NonZeroU64::new(6000))).unwrap();
    assert!(!t.configured().unwrap());
    for (tier, key, value) in [
        ("STANDARD", "tier", "move"),
        ("ARCH", "", "v"),
        ("ARCH", "k", "v?"),
    ] {
        assert!(apply(TierChange::RustFs(tier.into(), key.into(), value.into())).is_err());
    }
    apply(TierChange::RustFs(
        "ARCH".into(),
        "tier".into(),
        "move".into(),
    ))
    .unwrap();
    assert!(t.configured().unwrap());
    let checkpoint = m.export_serving_checkpoint_bytes().unwrap();
    let copy =
        ContractCoreFixture::new_with_format_info("enabled-copy", f.format_info().clone()).unwrap();
    let restored = copy.meta();
    restored
        .import_serving_checkpoint_bytes(&checkpoint)
        .unwrap();
    let policy = restored.tier_policy_store().unwrap();
    let sample = policy.sample(TierTarget::Volume).unwrap();
    assert_eq!(sample.rustfs_tag(), Some(&("tier".into(), "move".into())));
    assert_eq!(sample.hot_quota().unwrap().get(), 6000);
    apply(TierChange::HotQuota(None)).unwrap();
    assert!(t.configured().unwrap());
    apply(TierChange::Configure(None)).unwrap();
    assert!(!t.configured().unwrap());
}

#[test]
fn journal_alone_protects_provider_binding_after_restart() {
    check_journal_binding(true);
}

#[test]
fn tagless_journal_protects_mapping_after_restart() {
    check_journal_binding(false);
}

fn check_journal_binding(attested: bool) {
    use studiofs_meta::tier::{TierIntent, TierOperation};
    let f = ContractCoreFixture::new("tier-journal").unwrap();
    let m = f.meta();
    let t = m.tier_policy_store().unwrap();
    let attest = || TierChange::RustFs("ARCH".into(), "tier".into(), "move".into());
    let initial = if attested {
        attest()
    } else {
        TierChange::Configure(Some("ARCH".into()))
    };
    t.compare_and_set(&t.sample(TierTarget::Volume).unwrap(), initial)
        .unwrap();
    let item = TierIntent {
        id: [1; 16],
        ino: 77,
        epoch: 8,
        object: 9,
        policy_revision: 3,
        head: 2,
        encoded_len: std::num::NonZeroU64::MIN,
        digest: [2; 32],
        binding: [3; 32],
        operation: TierOperation::Protect,
    };
    m.apply_replica_events_to_base(&[studiofs_meta::MetaEvent::SetXattr {
        ino: CONTROL_INO,
        name: format!("system.studiofs.tier.receipt.{:020}", item.object).into_bytes(),
        value: postcard::to_stdvec(&(3_u64, item)).unwrap(),
        flags: 0,
    }])
    .unwrap();
    let copy =
        ContractCoreFixture::new_with_format_info("journal-copy", f.format_info().clone()).unwrap();
    let restored = copy.meta();
    restored
        .import_serving_checkpoint_bytes(&m.export_serving_checkpoint_bytes().unwrap())
        .unwrap();
    let policy = restored.tier_policy_store().unwrap();
    let sample = || policy.sample(TierTarget::Volume).unwrap();
    let before = sample();
    assert!(before.pending().is_none() && before.receipts().is_empty());
    assert_eq!(before.rustfs_tag().is_some(), attested);
    let mut changes = vec![
        TierChange::Configure(None),
        TierChange::Configure(Some("OTHER".into())),
        TierChange::RustFs("OTHER".into(), "tier".into(), "move".into()),
    ];
    if attested {
        changes.push(TierChange::Configure(Some("ARCH".into())));
        changes.push(TierChange::RustFs(
            "ARCH".into(),
            "other".into(),
            "move".into(),
        ));
    }
    for change in changes {
        assert!(matches!(
            policy.compare_and_set(&before, change),
            Err(TierError::Stale)
        ));
        assert!(sample() == before);
    }
    policy.compare_and_set(&before, attest()).unwrap();
    policy
        .compare_and_set(&sample(), TierChange::HotQuota(None))
        .unwrap();
    assert!(matches!(
        policy.compare_and_set(&sample(), TierChange::Configure(None)),
        Err(TierError::Stale)
    ));
}
