use super::*;
use crate::contract_harness::{ContractCoreFixture, ContractCoreOp, contract_format_info};
use crate::shared_metadata::replication::local_state::LOCAL_PG_VERSION_COUNTER;
use crate::{MetaInodes, MetaNamespace};
pub(crate) fn start() -> Cut {
    Cut {
        volume: [1; 16],
        head: 4,
        revision: 0,
    }
}
pub(crate) fn attach() -> Request {
    Request {
        id: [2; 16],
        expected: start(),
        slot: Slot {
            parent: 2,
            name: b"media".to_vec(),
        },
        op: Operation::Attach {
            source: source(),
            credential: [4; 16],
        },
    }
}
pub(crate) fn source() -> Source {
    Source {
        endpoint: "https://s3.example.test".into(),
        region: "eu-1".into(),
        bucket: "media".into(),
        prefix: "camera/raw".into(),
    }
}
#[test]
fn descriptor_replays_its_source_and_rejects_unsafe_configuration() {
    let mut image = Image::empty(start());
    image.apply(&attach(), true).unwrap();
    let restored = Image::restore(image.cut, &image.export().unwrap()).unwrap();
    assert_eq!(restored.active[&attach().slot].source, source());
    let base = source();
    for bad in [
        Source {
            endpoint: "https://user:pw@s3.example.test".into(),
            ..base.clone()
        },
        Source {
            endpoint: "https://s3.example.test?token=x".into(),
            ..base.clone()
        },
        Source {
            endpoint: "https://s3.example.test#x".into(),
            ..base.clone()
        },
        Source {
            endpoint: "file:///etc".into(),
            ..base.clone()
        },
        Source {
            bucket: String::new(),
            ..base.clone()
        },
        Source {
            bucket: "a/b".into(),
            ..base.clone()
        },
        Source {
            prefix: "a/../b".into(),
            ..base.clone()
        },
        Source {
            prefix: "a\nb".into(),
            ..base.clone()
        },
        Source {
            region: "x".repeat(300),
            ..base.clone()
        },
    ] {
        let request = Request {
            op: Operation::Attach {
                source: bad,
                credential: [4; 16],
            },
            ..attach()
        };
        assert_eq!(Image::empty(start()).prepare(&request), Err(Error::Denied));
    }
}
#[test]
fn retirement_ignores_a_local_name_collision_but_not_authority() {
    let mut image = Image::empty(start());
    let id = image.apply(&attach(), true).unwrap();
    let retire = Request {
        id: [6; 16],
        expected: image.cut,
        op: Operation::Retire(id),
        ..attach()
    };
    let mut a = authority(&retire);
    a.pending_or_equivalent_claim = true;
    a.nested_or_excluded = true;
    assert_eq!(a.validate(&retire), Ok(()));
    a.parent_access = AccessLevel::ReadOnly;
    assert_eq!(a.validate(&retire), Err(Error::Denied));
}
#[test]
fn activated_protection_is_bound_to_the_fence_epoch() {
    let r = attach();
    let mut policy = crate::volume_protocol::VolumeProtocol::baseline();
    assert_eq!(Protection::from_policy(&policy), Err(Error::NotEnabled));
    for name in ["byos.namespace.v1", "byos.history.v1"] {
        assert_eq!(Protection::from_policy(&policy), Err(Error::NotEnabled));
        policy
            .requirements
            .features
            .insert(name.into(), crate::volume_protocol::FeatureState::Required);
        policy.requirements.read.insert(name.into());
        policy.requirements.write.insert(name.into());
        policy.requirements.maintain.insert(name.into());
    }
    assert_eq!(Protection::from_policy(&policy), Err(Error::NotEnabled));
    policy.write_requirement = 2;
    let mut a = authority(&r);
    a.protection = Protection::from_policy(&policy).unwrap();
    a.fence.policy_epoch = policy.epoch;
    assert_eq!(a.validate(&r), Ok(()));
    a.fence.policy_epoch += 1;
    assert_eq!(a.validate(&r), Err(Error::Denied));
}
#[test]
fn retry_and_retire() {
    let mut s = Image::empty(start());
    let mut r = attach();
    let original = s.apply(&r, true).unwrap();
    assert_eq!(s.apply(&r, false), Ok(original));
    let initial = r.clone();
    r.op = Operation::Retire(original);
    assert_eq!(s.apply(&r, true), Err(Error::Reuse));
    r.id = [5; 16];
    assert_eq!(s.apply(&r, true), Err(Error::Conflict));
    r.expected = s.cut;
    assert_eq!(s.apply(&r, false), Err(Error::Denied));
    s.apply(&r, true).unwrap();
    let mut s = Image::restore(s.cut, &s.export().unwrap()).unwrap();
    assert_eq!(s.apply(&initial, true), Ok(original));
    let next = s
        .apply(
            &Request {
                id: [6; 16],
                expected: s.cut,
                ..initial
            },
            true,
        )
        .unwrap();
    assert_ne!(original.root, next.root);
    assert_ne!(original.attachment, next.attachment);
    assert_eq!(next.generation, 2);
    r.id = [7; 16];
    r.expected = s.cut;
    assert_eq!(s.apply(&r, true), Err(Error::Stale));
}
#[test]
fn paired_only() {
    let s = Image::empty(start());
    let mut data = s.export().unwrap();
    assert_eq!(Image::restore(start(), &data), Ok(s));
    assert_eq!(
        Image::restore(Cut { head: 5, ..start() }, &data),
        Err(Error::Corrupt)
    );
    data.push(0);
    assert_eq!(Image::restore(start(), &data), Err(Error::Corrupt));
}
#[test]
fn rejection() {
    let mut s = Image::empty(start());
    let mut r = attach();
    assert_eq!(s.apply(&r, false), Err(Error::Denied));
    r.slot.name = b"..".to_vec();
    assert_eq!(s.apply(&r, true), Err(Error::Denied));
    assert_eq!(s, Image::empty(start()));
}
#[test]
fn local_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("local");
    let db = redb::Database::create(&path).unwrap();
    let mut s = Image::empty(start());
    s.install(&db, None).unwrap();
    let id = s.apply(&attach(), true).unwrap();
    s.install(&db, Some(start())).unwrap();
    drop(db);
    let db = redb::Database::open(path).unwrap();
    assert_eq!(Image::reopen(&db, s.cut), Ok(s.clone()));
    let old = s.clone();
    s.apply(
        &Request {
            id: [9; 16],
            expected: s.cut,
            op: Operation::Retire(id),
            ..attach()
        },
        true,
    )
    .unwrap();
    s.install(&db, Some(old.cut)).unwrap();
    assert_eq!(old.install(&db, Some(old.cut)), Err(Error::Conflict));
    assert_eq!(Image::reopen(&db, s.cut), Ok(s));
}
#[test]
fn replay_gap() {
    let s = Image::empty(start());
    assert_eq!(
        s.replay(
            Cut {
                revision: 1,
                ..start()
            },
            &[]
        ),
        Err(Error::Corrupt)
    );
}
impl Image {
    fn apply(&mut self, r: &Request, allowed: bool) -> Result<Identity> {
        if let Some(id) = self.receipt(r)? {
            return Ok(id);
        }
        if !allowed {
            return Err(Error::Denied);
        }
        let record = self.prepare(r)?;
        self.advance(&record)?;
        Ok(record.identity)
    }
}
#[test]
fn unchanged_head_and_pruned_tail() {
    let initial = Image::empty(start());
    let event = initial.prepare(&attach()).unwrap();
    let bytes = event.wire().unwrap();
    let first = initial
        .replay(
            Cut {
                revision: 1,
                ..start()
            },
            std::slice::from_ref(&bytes),
        )
        .unwrap();
    let retire = first
        .prepare(&Request {
            id: [8; 16],
            expected: first.cut,
            op: Operation::Retire(event.identity),
            ..attach()
        })
        .unwrap()
        .wire()
        .unwrap();
    let end = Cut {
        revision: 2,
        ..start()
    };
    let checkpoint = Image::restore(first.cut, &first.export().unwrap()).unwrap();
    assert_eq!(
        checkpoint.replay(end, std::slice::from_ref(&retire)),
        initial.replay(end, &[bytes.clone(), retire])
    );
    assert_eq!(
        first.replay(end, std::slice::from_ref(&bytes)),
        Err(Error::Corrupt)
    );
    let mut bad = bytes;
    bad[4] = 99;
    assert_eq!(initial.replay(first.cut, &[bad]), Err(Error::Corrupt));
}
pub(crate) fn context() -> RemoteCallContext {
    RemoteCallContext::with_timeout(std::time::Duration::from_secs(10), Default::default())
}
pub(crate) fn authority(r: &Request) -> Authority {
    Authority {
        protection: Protection::Disposable,
        cut: r.expected,
        slot: r.slot.clone(),
        writable: true,
        published_tracked_ancestry: true,
        parent_access: AccessLevel::ReadWrite,
        pending_or_equivalent_claim: false,
        nested_or_excluded: false,
        fence: PublicationFence {
            expected_format_version: 7,
            write_requirement: 1,
            policy_epoch: 1,
            session_id: uuid::Uuid::from_bytes([2; 16]),
            session_owner: "fixture".into(),
            session_fencing_token: 1,
        },
    }
}
pub(crate) async fn submit(b: &mut dyn Backend, r: &Request, a: &Authority) -> Result<Identity> {
    match b.execute(&context(), Command::Apply(r, a)).await? {
        Reply::Applied(id) => Ok(id),
        _ => panic!("wrong reply"),
    }
}
pub(crate) async fn read(b: &mut dyn Backend) -> Image {
    let Reply::Stream(s) = b.execute(&context(), Command::Read).await.unwrap() else {
        panic!("wrong reply")
    };
    s.current().unwrap()
}
fn peer_fixture() -> ContractCoreFixture {
    let mut format = contract_format_info("peer");
    format.uuid = uuid::Uuid::from_bytes(start().volume).to_string();
    let fixture = ContractCoreFixture::new_with_format_info("peer", format).unwrap();
    fixture
        .meta()
        .set_counter(LOCAL_PG_VERSION_COUNTER, start().head)
        .unwrap();
    fixture
}

#[test]
fn byos_peer_reopens_retirement_before_accepting_a_new_generation() {
    let mut fixture = peer_fixture();
    let mut image = Image::empty(start());
    let first = image.apply(&attach(), true).unwrap();
    let active = Stream {
        checkpoint: image.clone(),
        head: image.cut,
        tail: vec![],
    };
    assert_eq!(
        fixture.meta().project_attachments(&active),
        Ok(image.clone())
    );
    image
        .apply(
            &Request {
                id: [6; 16],
                expected: image.cut,
                op: Operation::Retire(first),
                ..attach()
            },
            true,
        )
        .unwrap();
    let retired = Stream {
        checkpoint: image.clone(),
        head: image.cut,
        tail: vec![],
    };
    assert_eq!(
        fixture.reopen_meta().unwrap().project_attachments(&retired),
        Ok(image.clone())
    );
    let local = fixture.reopen_meta().unwrap();
    assert_eq!(local.project_attachments(&active), Err(Error::Corrupt));
    image.cut.head += 1;
    let next = image
        .prepare(&Request {
            id: [7; 16],
            expected: image.cut,
            ..attach()
        })
        .unwrap();
    image.advance(&next).unwrap();
    let replacement = Stream {
        head: image.cut,
        tail: vec![next.wire().unwrap()],
        ..retired.clone()
    };
    assert_eq!(local.project_attachments(&replacement), Err(Error::Stale));
    assert_eq!(local.project_attachments(&retired), Ok(retired.checkpoint));
    local
        .set_counter(LOCAL_PG_VERSION_COUNTER, image.cut.head)
        .unwrap();
    let projected = local.project_attachments(&replacement).unwrap();
    assert_eq!(projected.retired.get(&first.attachment), Some(&first));
    assert_eq!(
        projected.identity(&attach().slot).unwrap().generation,
        first.generation + 1
    );
    assert_eq!(projected, image);
}

// Shared by adapters. Supply two independent clients of one fresh volume.
pub(crate) async fn contract(first: &mut dyn Backend, peer: &mut dyn Backend) {
    let bytes = Image::empty(start()).portable(b"base").unwrap();
    first
        .execute(&context(), Command::Restore(start(), b"base", &bytes))
        .await
        .unwrap();
    assert!(matches!(
        peer.execute(&context(), Command::Restore(start(), b"base", &bytes))
            .await,
        Err(Error::Conflict)
    ));
    let one = attach();
    let two = Request {
        id: [8; 16],
        ..attach()
    };
    let a = authority(&one);
    let mut denied = authority(&one);
    denied.parent_access = AccessLevel::ReadOnly;
    assert_eq!(submit(first, &one, &denied).await, Err(Error::Denied));
    let mut lost = a.clone();
    lost.fence.session_fencing_token += 1;
    assert_eq!(submit(peer, &one, &lost).await, Err(Error::Denied));
    assert_eq!(read(first).await.cut, start());
    let (x, y) = tokio::join!(submit(first, &one, &a), submit(peer, &two, &a));
    let (winner, id) = match (x, y) {
        (Ok(id), Err(Error::Conflict)) => (one, id),
        (Err(Error::Conflict), Ok(id)) => (two, id),
        other => panic!("{other:?}"),
    };
    let live = read(peer).await;
    assert_eq!(live.active[&winner.slot].identity, id);
    assert_eq!(live.cut.head, start().head);
    let mut fixture = peer_fixture();
    let ordinary = fixture
        .apply_op(ContractCoreOp::CreateFile {
            parent: 1,
            name: b"ordinary".to_vec(),
            mode: 0o600,
        })
        .unwrap()
        .created_attr()
        .unwrap();
    assert_eq!(replay_peer(peer, &fixture.meta()).await.unwrap(), live);
    let occupied = Request {
        id: [10; 16],
        expected: live.cut,
        ..attach()
    };
    assert_eq!(
        submit(peer, &occupied, &authority(&occupied)).await,
        Err(Error::Occupied)
    );
    first
        .execute(&context(), Command::Checkpoint)
        .await
        .unwrap();
    assert_eq!(submit(peer, &winner, &denied).await, Ok(id));
    let retire = Request {
        id: [9; 16],
        expected: live.cut,
        op: Operation::Retire(id),
        ..attach()
    };
    let rival = Request {
        id: [11; 16],
        ..retire.clone()
    };
    let a = authority(&retire);
    let mut revoked = a.clone();
    revoked.parent_access = AccessLevel::NoAccess;
    assert_eq!(submit(first, &retire, &revoked).await, Err(Error::Denied));
    revoked.parent_access = AccessLevel::ReadWrite;
    revoked.writable = false;
    assert_eq!(submit(peer, &retire, &revoked).await, Err(Error::Denied));
    assert_eq!(read(first).await, live);
    let (x, y) = tokio::join!(submit(first, &retire, &a), submit(peer, &rival, &a));
    assert!(matches!(
        (x, y),
        (Ok(_), Err(Error::Conflict)) | (Err(Error::Conflict), Ok(_))
    ));
    // Resolve a lost reply after losing authority, even after compaction.
    let committed = if x.is_ok() { &retire } else { &rival };
    first
        .execute(&context(), Command::Checkpoint)
        .await
        .unwrap();
    assert_eq!(submit(peer, committed, &revoked).await, Ok(id));
    let end = read(first).await;
    assert_eq!((end.cut.head, end.cut.revision), (start().head, 2));
    assert_eq!(end.retired.get(&id.attachment), Some(&id));
    assert!(end.active.is_empty());
    let reopened = fixture.reopen_meta().unwrap();
    let retired = replay_peer(peer, &reopened).await.unwrap();
    assert_eq!(retired, end);
    assert_eq!(retired.generation, id.generation);
    assert_eq!(reopened.lookup(1, b"ordinary").unwrap().ino, ordinary.ino);
    assert_eq!(
        reopened.get_counter(LOCAL_PG_VERSION_COUNTER).unwrap(),
        start().head
    );
}

#[test]
fn portable_cut_binds_baseline_and_descriptor() {
    let mut image = Image::empty(start());
    image.apply(&attach(), true).unwrap();
    let bytes = image.portable(b"baseline").unwrap();
    assert_eq!(
        Image::import(image.cut, b"another", &bytes),
        Err(Error::Corrupt)
    );
    assert_eq!(
        Image::import(image.cut, b"baseline", &bytes),
        Ok(image.clone())
    );
    image.active.get_mut(&attach().slot).unwrap().source.bucket = "other".into();
    assert_eq!(image.export(), Err(Error::Corrupt));
}

#[test]
fn refuses_missing_and_rolled_back_header() {
    let s = Image::empty(start());
    assert_eq!(observe(None, None), Ok(None));
    assert_eq!(observe(Some(start()), None), Err(Error::Corrupt));
    let stream = Stream {
        head: start(),
        checkpoint: s,
        tail: vec![],
    };
    assert_eq!(
        observe(
            Some(Cut {
                revision: 1,
                ..start()
            }),
            Some(&stream)
        ),
        Err(Error::Corrupt)
    );
}

#[test]
fn restored_without_credentials_still_retires() {
    let mut source = Image::empty(start());
    let id = source.apply(&attach(), true).unwrap();
    let mut loaded = Image::import(
        source.cut,
        b"ordinary",
        &source.portable(b"ordinary").unwrap(),
    )
    .unwrap();
    assert_eq!(loaded.credential(&attach().slot, id), Ok([4; 16]));
    loaded
        .apply(
            &Request {
                id: [7; 16],
                expected: loaded.cut,
                op: Operation::Retire(id),
                ..attach()
            },
            true,
        )
        .unwrap();
    assert_eq!(loaded.credential(&attach().slot, id), Err(Error::Stale));
}

#[test]
fn authority_denies_conflicts_and_excluded_ancestry() {
    let r = attach();
    let mut a = authority(&r);
    a.pending_or_equivalent_claim = true;
    assert_eq!(a.validate(&r), Err(Error::Occupied));
    a.pending_or_equivalent_claim = false;
    a.nested_or_excluded = true;
    assert_eq!(a.validate(&r), Err(Error::Denied));
    a.nested_or_excluded = false;
    a.published_tracked_ancestry = false;
    assert_eq!(a.validate(&r), Err(Error::Denied));
    a.published_tracked_ancestry = true;
    a.writable = false;
    assert_eq!(a.validate(&r), Err(Error::Denied));
}

#[test]
fn replay_rejects_reused_root_and_exhaustion() {
    let mut image = Image::empty(start());
    let old = image.apply(&attach(), true).unwrap();
    image
        .apply(
            &Request {
                id: [6; 16],
                expected: image.cut,
                op: Operation::Retire(old),
                ..attach()
            },
            true,
        )
        .unwrap();
    let r = Request {
        id: [8; 16],
        expected: image.cut,
        ..attach()
    };
    let mut event = image.prepare(&r).unwrap();
    event.identity.root = old.root;
    assert_eq!(image.advance(&event), Err(Error::Corrupt));
    image.generation = u64::MAX;
    assert_eq!(image.prepare(&r), Err(Error::Exhausted));
    image.generation = 1;
    image.cut.revision = u64::MAX;
    assert_eq!(
        image.prepare(&Request {
            expected: image.cut,
            ..r
        }),
        Err(Error::Exhausted)
    );
}

#[test]
fn folded_and_unicode_equivalent_attachment_slots_are_rejected() {
    let mut image = Image::empty(start());
    let first = Request {
        id: [21; 16],
        expected: image.cut,
        slot: Slot {
            parent: 7,
            name: b"Media".to_vec(),
        },
        op: attach().op,
    };
    image.apply(&first, true).unwrap();

    // Case-folded equivalent in the same parent must fail with Occupied.
    let same_case = Request {
        id: [22; 16],
        expected: image.cut,
        slot: Slot {
            parent: 7,
            name: b"media".to_vec(),
        },
        op: attach().op,
    };
    assert_eq!(image.prepare(&same_case), Err(Error::Occupied));

    // Different parent may reuse the name.
    let other_parent = Request {
        id: [23; 16],
        expected: image.cut,
        slot: Slot {
            parent: 8,
            name: b"media".to_vec(),
        },
        op: attach().op,
    };
    image.apply(&other_parent, true).unwrap();

    // NFC vs NFD canonical equivalent in the same parent must also fail with Occupied.
    let nfc = Request {
        id: [24; 16],
        expected: image.cut,
        slot: Slot {
            parent: 7,
            name: "caf\u{00e9}".as_bytes().to_vec(),
        },
        op: attach().op,
    };
    image.apply(&nfc, true).unwrap();
    let nfd = Request {
        id: [25; 16],
        expected: image.cut,
        slot: Slot {
            parent: 7,
            name: "cafe\u{0301}".as_bytes().to_vec(),
        },
        op: attach().op,
    };
    assert_eq!(image.prepare(&nfd), Err(Error::Occupied));
}

use studiofs_data::crypto::{
    VolumeMasterKey,
    byos::{Binding, Credentials},
};
pub(crate) fn binding(k: credentials::Key) -> Binding {
    Binding {
        volume_uuid: uuid::Uuid::from_bytes(k.volume),
        attachment_id: uuid::Uuid::from_bytes(k.attachment),
        generation: k.generation.try_into().unwrap(),
        cred_ref: uuid::Uuid::from_bytes(k.reference),
    }
}
pub(crate) fn seal(k: credentials::Key) -> Result<credentials::Envelope> {
    let sealed = binding(k)
        .seal_for_install(
            &VolumeMasterKey::from_bytes([42; 32]),
            Credentials::new(&[31; 19], &[93; 37]).unwrap(),
        )
        .unwrap();
    Ok(credentials::Envelope {
        nonce: sealed.nonce,
        body: sealed.body,
        tag: sealed.tag,
    })
}

/// Read through one adapter and install exactly that verified cut.
async fn replay_peer(backend: &mut dyn Backend, local: &crate::RedbMetaEngine) -> Result<Image> {
    let Reply::Stream(stream) = backend.execute(&context(), Command::Read).await? else {
        return Err(Error::Corrupt);
    };
    local.project_attachments(&stream)
}

mod scheduling {
    use super::*;

    fn stream(image: &Image) -> Stream {
        Stream {
            head: image.cut,
            checkpoint: image.clone(),
            tail: vec![],
        }
    }

    #[test]
    fn bootstrap_poll_and_reconnect_sample_unchanged_head() {
        let mut fixture = peer_fixture();
        let mut image = Image::empty(start());
        for i in 0..3 {
            if i == 1 {
                image.apply(&attach(), true).unwrap();
            }
            let local = if i == 2 {
                fixture.reopen_meta().unwrap()
            } else {
                fixture.meta()
            };
            let (mut syncs, mut reads) = (0, 0);
            let result = refresh_peer(
                &local,
                || {
                    syncs += 1;
                    Ok(())
                },
                || {
                    reads += 1;
                    Ok(stream(&image))
                },
            );
            assert_eq!(result, Ok(image.clone()));
            assert_eq!((syncs, reads), (1, 1));
        }
    }

    #[test]
    fn stale_resamples_after_ordinary_catchup_with_a_bound() {
        let fixture = peer_fixture();
        let local = fixture.meta();
        let mut image = Image::empty(start());
        image.cut.head += 1;
        let mut reads = 0;
        let mut read = || {
            reads += 1;
            Ok(stream(&image))
        };
        assert_eq!(
            refresh_peer(&local, || Ok(()), &mut read),
            Err(Error::Stale)
        );
        let mut syncs = 0;
        let result = refresh_peer(
            &local,
            || {
                syncs += 1;
                if syncs == 2 {
                    local.set_counter(LOCAL_PG_VERSION_COUNTER, 5).unwrap();
                }
                Ok(())
            },
            &mut read,
        );
        assert_eq!(result, Ok(image.clone()));
        assert_eq!((syncs, reads), (2, 5));
    }

    #[test]
    fn failed_read_or_catchup_preserves_projection_and_fails_closed() {
        let fixture = peer_fixture();
        let local = fixture.meta();
        let initial = Image::empty(start());
        assert!(!local.attachments_observed().unwrap());
        refresh_peer(&local, || Ok(()), || Ok(stream(&initial))).unwrap();
        assert!(local.attachments_observed().unwrap());
        assert_eq!(
            refresh_peer(&local, || Ok(()), || Err(Error::Storage)),
            Err(Error::Storage)
        );
        assert_eq!(
            refresh_peer(&local, || Err(Error::Unavailable), || panic!("read")),
            Err(Error::Unavailable)
        );
        assert_eq!(
            refresh_peer(&local, || Ok(()), || Ok(stream(&initial))),
            Ok(initial.clone())
        );
    }

    #[test]
    fn published_slot_requires_the_replicated_parent_and_a_free_equivalent_name() {
        let fixture = peer_fixture();
        let local = fixture.meta();
        // The root exists locally but its base row was never replicated here.
        assert_eq!(local.published_slot_free(9999, b"media"), Ok(None));
    }
}

#[test]
#[ignore = "local cost probe for publication history"]
fn publication_history_cost() {
    for count in [100, 2000] {
        let mut image = Image::empty(start());
        for _ in 0..count {
            let mut req = attach();
            req.expected = image.cut;
            req.id = fresh();
            let id = image.apply(&req, true).unwrap();
            req.id = fresh();
            req.expected = image.cut;
            req.op = Operation::Retire(id);
            image.apply(&req, true).unwrap();
        }
        let clock = std::time::Instant::now();
        for _ in 0..5 {
            std::hint::black_box(&image).validate().unwrap();
        }
        eprintln!(
            "history {count} retired identities: {:?} per validation",
            clock.elapsed() / 5
        );
        let revision = image.cut.revision;
        let cache = PublicationCache::default();
        cache.install(image);
        assert!(cache.get(revision + 1).is_none());
        let clock = std::time::Instant::now();
        for _ in 0..10000 {
            std::hint::black_box(cache.get(revision).unwrap());
        }
        eprintln!(
            "history {count} retired identities: {:?} per cache lookup",
            clock.elapsed() / 10000
        );
    }
}
