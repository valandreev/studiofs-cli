use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use studiofs_meta::engine::MetaFormat;
use studiofs_meta::redb_engine::RedbMetaEngine;
use studiofs_meta::schema::{FormatInfo, ROOT_INO, shared_metadata_config};
use studiofs_meta::{
    shared_metadata::admin::{
        SharedCounterView, SharedEventView, SharedMetadataStateView, SharedVolumeRestore,
        SharedVolumeRestoreRows,
    },
    volume_protocol::VolumeProtocol,
};

use studiofs_meta::{
    MetaEngine, MetaOpenOptions, connect_shared_metadata_admin, open_meta_engine_with_options,
};
use uuid::Uuid;

use studiofs_data::{
    DataStore, DataStoreConfig,
    object::format_object_fragment_key,
    store::tier::{Capabilities, FreshClass},
};
use studiofs_meta::{
    MetaEvent,
    engine::{MetaFsOps, MetaInodes, MetaNamespace},
    schema::*,
    snapshot::{SnapshotOrigin, SnapshotRetention},
    tier::{TierChange, TierError, TierTarget},
    trash::CompressionPolicy,
};
use studiofs_vfs::{
    StudioVfs, VfsConfigRaw,
    vfs::tier::{TierAction, TierQuery},
};
use tokio_util::sync::CancellationToken;

// A synthetic checkpoint with a granted inode/payload namespace pair.
const OBJECT: u64 = (2 << 39) | 11;
struct Baseline;
impl SharedVolumeRestoreRows for Baseline {
    fn counters(&self) -> Box<dyn ExactSizeIterator<Item = SharedCounterView<'_>> + Send + '_> {
        Box::new(
            [
                SharedCounterView {
                    name: "next_client_slot",
                    value: 2,
                },
                SharedCounterView {
                    name: "next_allocator_namespace",
                    value: 3,
                },
            ]
            .into_iter(),
        )
    }
    fn events(&self) -> Box<dyn ExactSizeIterator<Item = SharedEventView<'_>> + Send + '_> {
        Box::new(std::iter::empty())
    }
}

fn client(
    path: &std::path::Path,
    format: &FormatInfo,
    checkpoint: &[u8],
    background_poll: bool,
) -> Arc<dyn MetaEngine> {
    let fresh = !path.exists();
    if fresh {
        let m = RedbMetaEngine::open(path).unwrap();
        m.set_format_info(format).unwrap();
        m.import_serving_checkpoint_bytes(checkpoint).unwrap();
    }
    open_meta_engine_with_options(
        path,
        MetaOpenOptions {
            background_poll,
            fresh_client: fresh,
            ..Default::default()
        },
    )
    .unwrap()
}

#[test]
#[ignore = "dedicated disposable loopback controllers and RustFS"]
fn tier_live_shared_reference() {
    for key in ["STUDIOFS_TEST_PG_DSN", "STUDIOFS_TEST_REDIS_URL"] {
        contract(key, Scenario::Shared)
    }
}

#[test]
#[ignore = "dedicated loopback controllers and RustFS with transition rule"]
fn tier_live_dispatch() {
    for key in ["STUDIOFS_TEST_PG_DSN", "STUDIOFS_TEST_REDIS_URL"] {
        contract(key, Scenario::Hot);
        contract(key, Scenario::Snapshot)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scenario {
    Churn,
    Incremental,
    Paged,
    Park,
    Auto,
    #[cfg(feature = "shared-demand")]
    Recall,
    Shared,
    Snapshot,
    Hot,
    PendingUnlink,
    Moved,
    Retained,
    Hidden,
}

#[test]
#[ignore = "dedicated loopback controllers and RustFS"]
fn tier_live_pending_alias_unlink() {
    for key in ["STUDIOFS_TEST_PG_DSN", "STUDIOFS_TEST_REDIS_URL"] {
        contract(key, Scenario::PendingUnlink);
    }
}

#[test]
#[ignore = "dedicated loopback controllers and RustFS with transition rule"]
fn tier_live_unlinked_after_dispatch() {
    for key in ["STUDIOFS_TEST_PG_DSN", "STUDIOFS_TEST_REDIS_URL"] {
        contract(key, Scenario::Retained);
    }
}

#[test]
#[ignore = "dedicated loopback controllers and RustFS with transition rule"]
fn tier_live_moved_after_dispatch() {
    for key in ["STUDIOFS_TEST_PG_DSN", "STUDIOFS_TEST_REDIS_URL"] {
        contract(key, Scenario::Moved);
    }
}

#[test]
#[ignore = "dedicated loopback controllers and RustFS with transition rule"]
fn tier_live_hidden_after_dispatch() {
    for key in ["STUDIOFS_TEST_PG_DSN", "STUDIOFS_TEST_REDIS_URL"] {
        contract(key, Scenario::Hidden);
    }
}

#[test]
#[ignore = "dedicated loopback controllers and RustFS with transition rule"]
fn tier_live_automatic() {
    for key in ["STUDIOFS_TEST_PG_DSN", "STUDIOFS_TEST_REDIS_URL"] {
        contract(key, Scenario::Auto);
    }
}

#[test]
#[ignore = "isolated loopback controllers and RustFS"]
fn tier_pages_churn() {
    for key in ["STUDIOFS_TEST_PG_DSN", "STUDIOFS_TEST_REDIS_URL"] {
        contract(key, Scenario::Churn)
    }
}
#[test]
#[ignore = "isolated loopback controllers and RustFS"]
fn tier_pages_incremental() {
    for key in ["STUDIOFS_TEST_PG_DSN", "STUDIOFS_TEST_REDIS_URL"] {
        contract(key, Scenario::Incremental)
    }
}
#[test]
#[ignore = "isolated loopback controllers and RustFS"]
fn tier_pages_inventory() {
    for key in ["STUDIOFS_TEST_PG_DSN", "STUDIOFS_TEST_REDIS_URL"] {
        contract(key, Scenario::Paged)
    }
}
#[test]
#[ignore = "isolated loopback controllers and RustFS"]
fn tier_pages_park() {
    for key in ["STUDIOFS_TEST_PG_DSN", "STUDIOFS_TEST_REDIS_URL"] {
        contract(key, Scenario::Park)
    }
}

fn contract(source: &str, scenario: Scenario) {
    let solo = scenario != Scenario::Shared;
    let dispatch = solo && scenario != Scenario::Snapshot;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let url = |key| {
        let s = std::env::var(key).expect("disposable test server required");
        assert_eq!(url::Url::parse(&s).unwrap().host_str(), Some("127.0.0.1"));
        s
    };
    let mut src = rt
        .block_on(connect_shared_metadata_admin(&url(source)))
        .unwrap();
    rt.block_on(src.backend.provision_schema()).unwrap();
    let tmp = studiofs_test_support::workspace_target_tempdir("tier-");
    let mut fmt = studiofs_meta::contract_harness::contract_format_info("tier");
    fmt.uuid = Uuid::new_v4().to_string();
    fmt.name = format!("tier-{}", fmt.uuid);
    fmt.data_prefix = format!("{}/objects/", fmt.name);
    let oid = if solo {
        fmt.data_prefix = "vol/objects/".into();
        (2 << 39) | (uuid::Uuid::new_v4().as_u128() as u64 & 0xffff_ffff)
    } else {
        OBJECT
    };
    let address = std::env::var("STUDIOFS_TEST_TIER_ADDRESS")
        .unwrap()
        .parse::<std::net::SocketAddr>()
        .unwrap();
    assert!(address.ip().is_loopback());
    fmt.endpoint = format!("http://{address}");
    fmt.bucket = "source1242".into();
    fmt.access_key = std::env::var("STUDIOFS_TEST_TIER_ACCESS").unwrap();
    fmt.secret_key = std::env::var("STUDIOFS_TEST_TIER_SECRET").unwrap();
    fmt.metadata = shared_metadata_config(&src.metadata_dsn, 0);
    let data = (0..65536).map(|n| (n % 251) as u8).collect::<Vec<_>>();
    let seed = RedbMetaEngine::open(tmp.path().join("seed")).unwrap();
    seed.set_format_info(&fmt).unwrap();
    seed.init_root(0, 0).unwrap();
    let cfg = DataStoreConfig::from(&fmt);
    let object = rt.block_on(async {
        let store = DataStore::new(&cfg).unwrap();
        let adapter = store
            .tier_provider(Capabilities {
                fresh: vec![FreshClass::Standard],
                ..Default::default()
            })
            .unwrap();
        adapter
            .create_fresh(
                &format_object_fragment_key(&fmt.data_prefix, oid, 0),
                data.clone().into(),
                "STANDARD",
                CompressionPolicy::zstd_default(),
            )
            .await
            .unwrap()
    });
    let paged = matches!(
        scenario,
        Scenario::Paged | Scenario::Incremental | Scenario::Churn
    );
    let auto = paged || matches!(scenario, Scenario::Auto | Scenario::Park);
    #[cfg(feature = "shared-demand")]
    let auto = auto || scenario == Scenario::Recall;
    let mut fixture = vec![object.clone()];
    let names: &[u8] = if paged {
        b"bcdefghijklmnopqrstuvwxyz0123456789-~"
    } else if auto {
        b"bcdefghijk"
    } else {
        b"ab"
    };
    for (index, &letter) in names.iter().enumerate() {
        let name = &[letter];
        let duplicate = paged && letter == b'~';
        let oid = if duplicate {
            oid + 1
        } else if auto {
            oid + index as u64
        } else {
            oid
        };
        if auto && !duplicate && letter != b'b' {
            let other = rt.block_on(async {
                let store = DataStore::new(&cfg).unwrap();
                store
                    .tier_provider(Capabilities {
                        fresh: vec![FreshClass::Standard],
                        ..Default::default()
                    })
                    .unwrap()
                    .create_fresh(
                        &format_object_fragment_key(&fmt.data_prefix, oid, 0),
                        data.clone().into(),
                        "STANDARD",
                        CompressionPolicy::zstd_default(),
                    )
                    .await
                    .unwrap()
            });
            assert_eq!(other.encoded_len, object.encoded_len);
            fixture.push(other);
        }
        if solo && name == b"a" {
            continue;
        }
        let mut a = seed
            .create_file_with_ino((1 << 39) | u64::from(name[0]), ROOT_INO, name, 0, 0, 0o644)
            .unwrap();
        if auto {
            a.mtime = index as i64 + 1;
        }
        a.size = 65536;
        a.committed_size = a.size;
        a.content_epoch = 1;
        a.committed_content_epoch = 1;
        let slice = SliceRecord {
            slice_id: SliceId(1),
            order: SliceOrder(1),
            range: SliceRange::new(0, 65536).unwrap(),
            payload: Some(PayloadRef::new_full(oid, 65536)),
            payload_state: PayloadRefState::Published,
        };
        seed.apply_replica_events_to_base(&[
            MetaEvent::SetAttr { attr: a.clone() },
            MetaEvent::AddEntry {
                parent: ROOT_INO,
                name: name.to_vec(),
                entry: seed.lookup(ROOT_INO, name).unwrap(),
            },
            MetaEvent::PublishRegularFileBaseSlices {
                ino: a.ino,
                chunk_slices: vec![(ChunkId(0), vec![slice])],
            },
        ])
        .unwrap();
        seed.set_attr(&a).unwrap();
    }
    let checkpoint = seed.export_serving_checkpoint_bytes().unwrap();
    // Load the populated checkpoint through the restore path. Fresh volume
    // initialization does not seed Valkey's object-reference ledger.
    let id = rt
        .block_on(src.backend.restore_volume(SharedVolumeRestore {
            name: &fmt.name,
            uuid: &fmt.uuid,
            block_size: fmt.block_size.try_into().unwrap(),
            state: SharedMetadataStateView {
                format_version: fmt.format_version.try_into().unwrap(),
                head_version: 0,
                checkpoint_version: 0,
                checkpoint: &checkpoint,
                checkpoint_sha256: &Sha256::digest(&checkpoint),
                format_info: &serde_json::to_vec(&fmt).unwrap(),
                publication_state: "published",
                generation: 1,
            },
            volume_protocol: &VolumeProtocol::baseline(),
            rows: &Baseline,
            lease_renew_interval: Duration::from_secs(5),
        }))
        .unwrap();
    fmt.metadata = shared_metadata_config(&src.metadata_dsn, id);
    // Long-lived automatic owners require the normal lease renewal worker.
    // The single-step race fixtures deliberately control their own replay.
    let m = client(&tmp.path().join("m"), &fmt, &checkpoint, auto);
    m.sync_metadata().unwrap();
    let peer = client(&tmp.path().join("peer"), &fmt, &checkpoint, auto);
    peer.sync_metadata().unwrap();
    if solo {
        let port = m.tier_policy_store().unwrap();
        let change = |change| {
            port.compare_and_set(&port.sample(TierTarget::Volume).unwrap(), change)
                .unwrap()
        };
        change(TierChange::Configure(Some("ARCH1242".into())));
        change(TierChange::HotQuota(std::num::NonZeroU64::new(if auto {
            (if paged {
                31
            } else if scenario == Scenario::Park {
                7
            } else {
                8
            }) * object.encoded_len
        } else {
            512
        })));
        let parent = if dispatch {
            let project = m.create_dir(ROOT_INO, b"project", 0, 0, 0o755).unwrap().ino;
            let clips = m.create_dir(project, b"clips", 0, 0, 0o755).unwrap().ino;
            for &letter in if auto { names } else { b"b" } {
                m.rename(ROOT_INO, &[letter], clips, &[letter]).unwrap();
            }
            m.flush_metadata().unwrap();
            m.sync_metadata().unwrap();
            clips
        } else {
            ROOT_INO
        };
        let file = TierTarget::entry(parent, b"b", m.lookup(parent, b"b").unwrap().ino);
        port.compare_and_set(
            &port.sample(file.clone()).unwrap(),
            TierChange::Set(studiofs_meta::tier::TierChoice::Default),
        )
        .unwrap();
        if auto {
            for &letter in &names[1..] {
                let target =
                    TierTarget::entry(parent, &[letter], m.lookup(parent, &[letter]).unwrap().ino);
                let choice = if letter == b'c' {
                    studiofs_meta::tier::TierChoice::Hot
                } else {
                    studiofs_meta::tier::TierChoice::Default
                };
                port.compare_and_set(&port.sample(target).unwrap(), TierChange::Set(choice))
                    .unwrap();
            }
        }
        assert!(port.acquire_coordinator().unwrap());
        let token = change(TierChange::Claim).claimed.unwrap();
        let owner = port.sample(file.clone()).unwrap();
        port.qualify(&owner, token, oid).unwrap();
        assert!(port.qualify(&owner, token, oid + 1).is_err());
        if scenario == Scenario::PendingUnlink {
            let hot = m.create_dir(ROOT_INO, b"hot", 0, 0, 0o755).unwrap().ino;
            let ino = m.lookup(parent, b"b").unwrap().ino;
            m.link(ino, hot, b"alias").unwrap();
            m.flush_metadata().unwrap();
            m.sync_metadata().unwrap();
            port.compare_and_set(
                &port
                    .sample(TierTarget::entry(ROOT_INO, b"hot", hot))
                    .unwrap(),
                TierChange::Set(studiofs_meta::tier::TierChoice::Hot),
            )
            .unwrap();
            peer.sync_metadata().unwrap();
            assert_eq!(peer.lookup(hot, b"alias").unwrap().ino, ino);
            assert_eq!(peer.get_attr(ino).unwrap().nlink, 2);
            m.unlink(hot, b"alias").unwrap();
            assert_eq!(m.get_attr(ino).unwrap().nlink, 1);
            let merged = port.sample(file.clone()).unwrap();
            port.validate(&port.sample(TierTarget::Volume).unwrap(), token)
                .unwrap();
            assert!(
                port.qualify(&merged, token, oid).is_err(),
                "published alias still exists"
            );
            port.release_coordinator().unwrap();
            return;
        }
        if dispatch {
            let project = TierTarget::entry(
                ROOT_INO,
                b"project",
                m.lookup(ROOT_INO, b"project").unwrap().ino,
            );
            for choice in [
                studiofs_meta::tier::TierChoice::Hot,
                studiofs_meta::tier::TierChoice::Default,
            ] {
                let hot = choice == studiofs_meta::tier::TierChoice::Hot;
                port.compare_and_set(
                    &port.sample(project.clone()).unwrap(),
                    TierChange::Set(choice),
                )
                .unwrap();
                assert_eq!(
                    port.qualify(&port.sample(file.clone()).unwrap(), token, oid)
                        .is_ok(),
                    !hot
                );
            }
            use studiofs_data::store::tier::{ExclusiveTag, Placement, RestoreState, RustFs};
            use studiofs_vfs::vfs::tier::{
                budget::Decision,
                dispatch::{Progress, Worker},
            };
            let caps = Capabilities {
                tag: Some(ExclusiveTag {
                    key: "tier".into(),
                    value: "move".into(),
                }),
                rustfs: Some(RustFs {
                    version: "1.1.0".into(),
                    tier: "ARCH1242".into(),
                    restore: true,
                }),
                ..Default::default()
            };
            let store = rt.block_on(async { DataStore::new(&cfg).unwrap() });
            let adapter = store.tier_provider(caps.clone()).unwrap();
            let unrelated = store
                .tier_provider(Capabilities {
                    tag: Some(ExclusiveTag {
                        key: "owner".into(),
                        value: "fixture".into(),
                    }),
                    ..Default::default()
                })
                .unwrap();
            rt.block_on(unrelated.select(&object, true)).unwrap();
            // A final failed fence check must prevent the actual PUT.
            assert!(
                rt.block_on(adapter.select_checked(&object, true, || false))
                    .is_err()
            );
            assert_eq!(
                rt.block_on(adapter.observe(&object)).unwrap().selected,
                Ok(false)
            );
            let worker = Worker {
                store: &store,
                port,
                token,
                capabilities: caps.clone(),
            };
            if matches!(scenario, Scenario::Incremental | Scenario::Churn) {
                let publish = |serial: u64| {
                    peer.sync_metadata().unwrap();
                    let mut a = peer
                        .create_file(
                            parent,
                            format!("new-media-{serial}").as_bytes(),
                            0,
                            0,
                            0o644,
                        )
                        .unwrap();
                    a.size = 65536;
                    a.content_epoch = 1;
                    peer.set_attr(&a).unwrap();
                    let new_id = oid - serial;
                    let other = rt.block_on(async {
                        store
                            .tier_provider(Capabilities {
                                fresh: vec![FreshClass::Standard],
                                ..Default::default()
                            })
                            .unwrap()
                            .create_fresh(
                                &format_object_fragment_key(&fmt.data_prefix, new_id, 0),
                                data.clone().into(),
                                "STANDARD",
                                CompressionPolicy::zstd_default(),
                            )
                            .await
                            .unwrap()
                    });
                    let slice = SliceRecord {
                        slice_id: SliceId(1),
                        order: SliceOrder(1),
                        range: SliceRange::new(0, 65536).unwrap(),
                        payload: Some(PayloadRef::new_full(new_id, 65536)),
                        payload_state: PayloadRefState::LocalOnly,
                    };
                    peer.flush_regular_file_overlay_slices(a.ino, &[(ChunkId(0), vec![slice])])
                        .unwrap();
                    assert!(
                        peer.mark_regular_file_overlay_object_uploaded_if_matches(a.ino, 1, new_id)
                            .unwrap()
                    );
                    assert!(
                        peer.publish_regular_file_overlay_to_base_if_matches(a.ino, 1)
                            .unwrap()
                    );
                    peer.flush_metadata().unwrap();
                    peer.sync_metadata().unwrap();
                    m.sync_metadata().unwrap();
                    assert_eq!(m.get_attr(a.ino).unwrap().committed_size, 65536);
                    other
                };
                let mut sweep = worker.start_sweep().unwrap();
                let mut originals = fixture.iter().map(|r| r.encoded_len).sum::<u64>();
                let mut count = fixture.len();
                if scenario == Scenario::Churn {
                    let base = port.sample(TierTarget::Volume).unwrap().cut();
                    for group in 0..3 {
                        let std::ops::ControlFlow::Continue(next) = rt
                            .block_on(sweep.advance())
                            .expect("foreground publication invalidated discovery")
                        else {
                            panic!("premature decision")
                        };
                        sweep = next;
                        for offset in 0..if group == 2 { 12 } else { 14 } {
                            let item = publish(2 + group * 14 + offset);
                            originals += item.encoded_len;
                            count += 1;
                        }
                    }
                    eprintln!("{source} from cut {base} through 40 publications");
                }
                while sweep.observed_keys() == 0 {
                    let std::ops::ControlFlow::Continue(next) =
                        rt.block_on(sweep.advance()).unwrap()
                    else {
                        panic!("early decision")
                    };
                    sweep = next;
                }
                assert_eq!(sweep.observed_keys(), 32);
                let first = std::time::Instant::now();
                let initial = port.sample(TierTarget::Volume).unwrap().cut();
                // Exercise the real age boundary independently of replication.
                let age = Duration::from_secs(if scenario == Scenario::Churn { 0 } else { 16 });
                std::thread::sleep(age.saturating_sub(first.elapsed()));
                assert!(first.elapsed() >= age);
                let mut reserve = 0;
                if scenario == Scenario::Churn {
                    for serial in 42..44 {
                        reserve += publish(serial).encoded_len;
                        count += 1;
                    }
                    let std::ops::ControlFlow::Continue(next) =
                        rt.block_on(sweep.advance()).unwrap()
                    else {
                        panic!("early decision")
                    };
                    sweep = next;
                    assert_eq!(
                        sweep.observed_keys(),
                        64,
                        "new publications starved original keys"
                    );
                }
                let other = publish(1);
                let cut = port.sample(TierTarget::Volume).unwrap().cut();
                assert!(cut > initial);
                let report = loop {
                    match rt
                        .block_on(sweep.advance())
                        .expect("published tail should preserve the completed scan")
                    {
                        std::ops::ControlFlow::Continue(next) => sweep = next,
                        std::ops::ControlFlow::Break(report) => break report,
                    }
                };
                assert_eq!(report.cut, cut);
                assert_eq!(report.keys, count + 1);
                assert_eq!(report.hot, originals);
                assert_eq!(report.unknown, reserve + other.encoded_len);
                assert_eq!((report.remote, report.pending), (0, 0));
                assert!(report.observed.elapsed().unwrap() >= age);
                assert_eq!(
                    port.sample(TierTarget::Volume)
                        .unwrap()
                        .pending()
                        .unwrap()
                        .object,
                    oid
                );
                assert_eq!(
                    rt.block_on(adapter.observe(&other)).unwrap().selected,
                    Ok(false)
                );
                eprintln!("{source} aged {report:?}, original cut {initial}");
                port.release_coordinator().unwrap();
                if scenario == Scenario::Churn {
                    // A different coordinator settles the dispatched operation.
                    // The new target keeps this proof to one actual movement.
                    peer.sync_metadata().unwrap();
                    let next = peer.tier_policy_store().unwrap();
                    assert!(next.acquire_coordinator().unwrap());
                    let update = |op| {
                        next.compare_and_set(&next.sample(TierTarget::Volume).unwrap(), op)
                            .unwrap()
                    };
                    let size = object.encoded_len;
                    update(TierChange::HotQuota(std::num::NonZeroU64::new(84 * size)));
                    let successor = update(TierChange::Claim).claimed.unwrap();
                    rt.block_on(async {
                        tokio::time::timeout(Duration::from_secs(90), async {
                            while adapter.observe(&object).await.unwrap().placement
                                != Placement::Transitioned
                            {
                                tokio::time::sleep(Duration::from_millis(250)).await;
                            }
                        })
                        .await
                        .unwrap()
                    });
                    assert!(rt.block_on(worker.cycle()).is_err());
                    let replacement = Worker {
                        port: next,
                        token: successor,
                        ..worker
                    };
                    let settled = rt
                        .block_on(replacement.run_batch(&CancellationToken::new()))
                        .unwrap();
                    eprintln!("{source} confirmed {settled:?}");
                    assert_eq!(
                        (
                            settled.keys,
                            settled.hot,
                            settled.remote,
                            settled.pending,
                            settled.unknown
                        ),
                        (
                            79,
                            originals + reserve + other.encoded_len - size,
                            size,
                            0,
                            0
                        )
                    );
                    // The first coordinator recorded 76 observations. One now
                    // belongs to the pending selection and must be probed.
                    // Reading the three new samples back would imply a rescan.
                    assert_eq!(settled.reused, 75, "settlement rebuilt an unchanged graph");
                    next.release_coordinator().unwrap();
                }
                return;
            }
            if matches!(scenario, Scenario::Park | Scenario::Paged) {
                use studiofs_meta::tier::TierOperation;
                let size = object.encoded_len;
                let mut first_page = None;
                if paged {
                    // A page boundary is never authority to act.
                    for action in 0..3 {
                        let cut = port.sample(TierTarget::Volume).unwrap();
                        let mut cursor = port.start_index(&cut, token).unwrap();
                        assert!(!port.index_page(&mut cursor).unwrap());
                        assert!(cursor.next_key().is_err());
                        let mut partial = worker.start_sweep().unwrap();
                        for _ in 0..20 {
                            let std::ops::ControlFlow::Continue(next) =
                                rt.block_on(partial.advance()).unwrap()
                            else {
                                panic!("early decision")
                            };
                            partial = next;
                            if partial.observed_keys() > 0 {
                                break;
                            }
                        }
                        assert_eq!(partial.observed_keys(), 32);
                        first_page.get_or_insert_with(std::time::SystemTime::now);
                        peer.sync_metadata().unwrap();
                        match action {
                            0 => {
                                peer.create_dir(parent, b"extra", 0, 0, 0o755).unwrap();
                            }
                            1 => {
                                peer.rename(parent, b"extra", parent, b"changed").unwrap();
                            }
                            _ => {
                                let inode = peer.lookup(parent, b"e").unwrap().ino;
                                peer.link(inode, parent, b"alias").unwrap();
                            }
                        }
                        peer.flush_metadata().unwrap();
                        peer.sync_metadata().unwrap();
                        assert!(matches!(
                            port.index_page(&mut cursor),
                            Err(TierError::Stale)
                        ));
                        assert!(matches!(
                            rt.block_on(partial.advance()),
                            Err(studiofs_vfs::vfs::tier::dispatch::DispatchError::Control(
                                TierError::Stale
                            ))
                        ));
                        assert_eq!(
                            rt.block_on(adapter.observe(&object)).unwrap().selected,
                            Ok(false)
                        );
                        m.sync_metadata().unwrap();
                    }
                    let mut scan = port
                        .start_index(&port.sample(TierTarget::Volume).unwrap(), token)
                        .unwrap();
                    let mut pages = 1;
                    while !port.index_page(&mut scan).unwrap() {
                        pages += 1;
                        assert!(pages < 20)
                    }
                    let mut seen = std::collections::BTreeMap::new();
                    while let Some(k) = scan.next_key().unwrap() {
                        assert!(seen.insert(k.object, k.owner).is_none())
                    }
                    assert_eq!(seen.len(), fixture.len());
                    assert_eq!(seen[&(oid + 1)], None, "shared reference");
                    assert!(port.binding(seen[&(oid + 3)].unwrap()).unwrap().is_none());
                    eprintln!(
                        "{source} {pages} controller pages and {} unique keys",
                        seen.len()
                    );
                }
                let intent = port
                    .sample(file.clone())
                    .unwrap()
                    .intent(
                        oid,
                        size.try_into().unwrap(),
                        object.stfs_sha256,
                        adapter.recovery_binding(&object.key).unwrap(),
                        TierOperation::Select,
                    )
                    .unwrap();
                let id = intent.id;
                change(TierChange::Begin(token, Box::new(intent)));
                if paged {
                    change(TierChange::Journal(token, id));
                    assert!(
                        matches!(
                            port.compare_and_set(
                                &port.sample(TierTarget::Volume).unwrap(),
                                TierChange::Settle(token, id, false)
                            ),
                            Err(TierError::Stale)
                        ),
                        "journal must precede inline settlement"
                    );
                }
                // Lost reply before tag dispatch. There is no way to prove
                // an unselected STANDARD key cannot still transition.
                change(TierChange::Reconcile(
                    token,
                    id,
                    Some(TierOperation::Protect),
                ));
                if paged {
                    // Simulate loss of the client after the write-ahead event.
                    change(TierChange::Journal(token, id));
                    assert_eq!(
                        port.sample(TierTarget::Volume)
                            .unwrap()
                            .pending()
                            .unwrap()
                            .id,
                        id
                    );
                }
                let report = rt.block_on(worker.cycle()).unwrap();
                if let Some(first) = first_page {
                    assert_eq!(report.reused, 31);
                    assert!(
                        report.observed <= first,
                        "lost all completed HEAD work across peer writes"
                    );
                }
                assert_eq!(report.keys, fixture.len());
                assert_eq!(
                    report.hot + report.pending,
                    fixture.iter().map(|p| p.encoded_len).sum::<u64>()
                );
                assert!(
                    port.sample(TierTarget::Volume).unwrap().pending().is_none(),
                    "withdrawn key monopolizes slot"
                );
                let duplicate = port
                    .sample(file.clone())
                    .unwrap()
                    .intent(
                        oid,
                        size.try_into().unwrap(),
                        object.stfs_sha256,
                        adapter.recovery_binding(&object.key).unwrap(),
                        TierOperation::Select,
                    )
                    .unwrap();
                assert!(
                    matches!(
                        port.compare_and_set(
                            &port.sample(TierTarget::Volume).unwrap(),
                            TierChange::Begin(token, Box::new(duplicate))
                        ),
                        Err(TierError::Protected)
                    ),
                    "parked key must remain protected"
                );
                let second = rt.block_on(worker.cycle()).unwrap();
                assert_eq!(second.pending, size);
                if !paged {
                    assert_eq!(
                        second.decision,
                        Decision::Refresh,
                        "one uncertain key exceeds this small target's tolerance"
                    );
                    assert!(port.sample(TierTarget::Volume).unwrap().pending().is_none());
                    port.release_coordinator().unwrap();
                    return;
                }

                assert_eq!(
                    port.sample(TierTarget::Volume)
                        .unwrap()
                        .pending()
                        .unwrap()
                        .object,
                    oid + 2
                );
                // Model a late selection at the provider on a separately
                // requalified default owner. No protected payload is tagged.
                rt.block_on(adapter.select_checked(&object, true, || {
                    port.sample(file.clone())
                        .and_then(|s| port.qualify(&s, token, oid))
                        .is_ok()
                }))
                .unwrap();
                let stale = port.sample(TierTarget::Volume).unwrap();
                let mut cursor = port.start_index(&stale, token).unwrap();
                assert!(!port.index_page(&mut cursor).unwrap());
                port.release_coordinator().unwrap();
                peer.sync_metadata().unwrap();
                let next = peer.tier_policy_store().unwrap();
                assert!(next.acquire_coordinator().unwrap());
                let update = |op| {
                    next.compare_and_set(&next.sample(TierTarget::Volume).unwrap(), op)
                        .unwrap()
                };
                update(TierChange::HotQuota(std::num::NonZeroU64::new(35 * size)));
                let successor = update(TierChange::Claim).claimed.unwrap();
                assert!(port.index_page(&mut cursor).is_err());
                let replacement = Worker {
                    port: next,
                    token: successor,
                    ..worker
                };
                // Wait only for real lifecycle evidence before compensation.
                rt.block_on(async {
                    tokio::time::timeout(Duration::from_secs(90), async {
                        for p in [&fixture[0], &fixture[2]] {
                            while adapter.observe(p).await.unwrap().placement
                                != Placement::Transitioned
                            {
                                tokio::time::sleep(Duration::from_millis(250)).await;
                            }
                        }
                    })
                    .await
                    .unwrap()
                });
                let outstanding = rt.block_on(replacement.cycle()).unwrap();
                assert_eq!((outstanding.pending, outstanding.remote), (2 * size, 0));
                let quiet = rt
                    .block_on(replacement.run_batch(&CancellationToken::new()))
                    .unwrap();
                let mut expected = 0;
                for (i, p) in fixture.iter().enumerate() {
                    let seen = rt.block_on(adapter.observe(p)).unwrap();
                    if i == 2 {
                        assert_eq!(seen.placement, Placement::Transitioned);
                        assert_eq!(seen.restore, RestoreState::Absent);
                        continue;
                    }
                    if i == 0 {
                        assert!(matches!(seen.restore, RestoreState::Temporary(_)))
                    } else {
                        assert_eq!(seen.placement, Placement::Standard)
                    }
                    assert_eq!(seen.selected, Ok(false));
                    expected += p.encoded_len;
                }
                assert_eq!(
                    (quiet.hot, quiet.remote, quiet.pending, quiet.unknown),
                    (expected, size, 0, 0)
                );
                assert_eq!(quiet.decision, Decision::Hold);
                eprintln!("{source} parked {report:?} takeover {outstanding:?} settled {quiet:?}");
                let mut pins = next
                    .start_index(&next.sample(TierTarget::Volume).unwrap(), successor)
                    .unwrap();
                assert!(!next.index_page(&mut pins).unwrap());
                let snapshots = studiofs_meta::open_remote_snapshot_backend(&fmt).unwrap();
                snapshots
                    .create_snapshot_v2(
                        SnapshotOrigin::Manual,
                        SnapshotRetention::manual(None).unwrap(),
                    )
                    .unwrap();
                while !next.index_page(&mut pins).unwrap() {}
                update(TierChange::HotQuota(std::num::NonZeroU64::new(30 * size)));
                let blocked = Worker {
                    token: update(TierChange::Claim).claimed.unwrap(),
                    ..replacement
                };
                assert!(rt.block_on(blocked.cycle()).unwrap().constrained);
                next.release_coordinator().unwrap();
                return;
            }
            if auto {
                let size = object.encoded_len;
                // Reference uses only fixture PUT receipts, independent expected cold
                // indexes and exact per-key provider observations.
                let reference = |remote: &[usize]| {
                    let mut sum = 0;
                    for (index, payload) in fixture.iter().enumerate() {
                        let state = rt.block_on(adapter.observe(payload)).unwrap();
                        if remote.contains(&index) {
                            assert_eq!(state.placement, Placement::Transitioned);
                            assert_eq!(state.restore, RestoreState::Absent);
                            assert_eq!(state.selected, Ok(true));
                        } else {
                            assert!(matches!(
                                (state.placement, state.restore),
                                (Placement::Standard, RestoreState::Absent)
                                    | (Placement::Transitioned, RestoreState::Temporary(_))
                            ));
                            assert_eq!(state.selected, Ok(false));
                            sum += payload.encoded_len;
                        }
                    }
                    sum
                };
                let baseline = reference(&[]);
                let initial = rt.block_on(worker.cycle()).unwrap();
                assert_eq!(
                    (initial.keys, initial.hot, initial.unknown),
                    (10, baseline, 0)
                );
                let selected = port.sample(TierTarget::Volume).unwrap();
                assert_eq!(
                    selected.pending().map(|p| p.object),
                    Some(oid),
                    "oldest eligible nested key should dispatch"
                );
                let mut offline = DataStoreConfig::from(&fmt);
                offline.endpoint = "http://127.0.0.1:0".into();
                let unavailable = rt.block_on(async { DataStore::new(&offline).unwrap() });
                let outage = Worker {
                    port,
                    token,
                    store: &unavailable,
                    capabilities: caps.clone(),
                };
                assert!(matches!(
                    rt.block_on(outage.cycle()),
                    Err(studiofs_vfs::vfs::tier::dispatch::DispatchError::Provider(
                        _
                    ))
                ));
                assert_eq!(
                    port.sample(TierTarget::Volume).unwrap().pending(),
                    selected.pending()
                );
                port.release_coordinator().unwrap();
                peer.sync_metadata().unwrap();
                let next = peer.tier_policy_store().unwrap();
                assert!(next.acquire_coordinator().unwrap());
                let successor = next
                    .compare_and_set(&next.sample(TierTarget::Volume).unwrap(), TierChange::Claim)
                    .unwrap()
                    .claimed
                    .unwrap();
                let second = Worker {
                    port: next,
                    token: successor,
                    store: &store,
                    capabilities: caps,
                };
                assert!(rt.block_on(worker.cycle()).is_err());
                let stop = CancellationToken::new();
                const TRANSITION_WAIT: Duration = Duration::from_secs(90);
                let settle_with_budget = |worker: &Worker<'_>, budget: Duration| {
                    use studiofs_vfs::vfs::tier::dispatch::DispatchError;
                    rt.block_on(async {
                        let started = std::time::Instant::now();
                        tokio::time::timeout(budget, async {
                            loop {
                                match worker.run_batch(&stop).await {
                                    Err(DispatchError::BatchPending) => {
                                        let state = worker.port.sample(TierTarget::Volume).unwrap();
                                        // A settlement on the last pass can also
                                        // leave only the next observation outstanding.
                                        assert!(
                                            state.pending().is_some()
                                                || !state.receipts().is_empty()
                                        );
                                        eprintln!(
                                            "{source} resuming {:?} on cut {} after {:?}, receipts={}",
                                            state.pending().map(|p| (p.operation, p.object)),
                                            state.cut(),
                                            started.elapsed(),
                                            state.receipts().len()
                                        );
                                        worker.port.validate(&state, worker.token).unwrap();
                                    }
                                    other => break other.unwrap(),
                                }
                            }
                        })
                        .await
                        .unwrap()
                    })
                };
                // The worker settles oid before selecting oid + 2, so each
                // transition can require a separate RustFS scanner pass.
                let final_estimate = settle_with_budget(&second, 2 * TRANSITION_WAIT);
                let settle = |worker: &Worker<'_>| settle_with_budget(worker, TRANSITION_WAIT);
                eprintln!("{source} size={size} initial={initial:?} settled={final_estimate:?}");
                assert_eq!(
                    (
                        final_estimate.hot,
                        final_estimate.unknown,
                        final_estimate.decision
                    ),
                    (reference(&[0, 2]), 0, Decision::Hold)
                );
                let stable = next.sample(TierTarget::Volume).unwrap();
                assert_eq!(
                    stable
                        .receipts()
                        .iter()
                        .map(|r| r.object)
                        .collect::<Vec<_>>(),
                    vec![oid, oid + 2]
                );
                assert!(stable.pending().is_none());
                assert_eq!(
                    rt.block_on(second.cycle()).unwrap().decision,
                    Decision::Hold
                );
                assert_eq!(next.sample(TierTarget::Volume).unwrap().cut(), stable.cut());
                assert_eq!(
                    rt.block_on(adapter.observe(&object)).unwrap().placement,
                    Placement::Transitioned
                );
                assert_eq!(
                    rt.block_on(store.get_payload_range_by_key_with_stats(&object.key, 1001..4188))
                        .unwrap()
                        .0
                        .as_ref(),
                    &data[1001..4188]
                );
                #[cfg(feature = "shared-demand")]
                if scenario == Scenario::Recall {
                    include!("tier_live/recall.rs");
                    return;
                }
                // A late hot edit must also be detected after slot retirement.
                m.sync_metadata().unwrap();
                port.compare_and_set(
                    &port.sample(file.clone()).unwrap(),
                    TierChange::Set(studiofs_meta::tier::TierChoice::Hot),
                )
                .unwrap();
                // The background replay may already have observed the edit.
                // In either case the old inventory must now be invalid.
                assert!(matches!(
                    next.validate(&stable, successor),
                    Err(TierError::Stale)
                ));
                peer.sync_metadata().unwrap();
                assert!(matches!(
                    next.validate(&stable, successor),
                    Err(TierError::Stale)
                ));
                next.compare_and_set(
                    &next.sample(TierTarget::Volume).unwrap(),
                    TierChange::HotQuota(std::num::NonZeroU64::new(9 * size)),
                )
                .unwrap();
                let renewed = next
                    .compare_and_set(&next.sample(TierTarget::Volume).unwrap(), TierChange::Claim)
                    .unwrap()
                    .claimed
                    .unwrap();
                let third = Worker {
                    token: renewed,
                    ..second
                };
                let restored = settle(&third);
                eprintln!("{source} restored={restored:?}");
                assert_eq!(
                    (restored.hot, restored.unknown, restored.decision),
                    (reference(&[2]), 0, Decision::Hold)
                );
                let service = rt.block_on(adapter.observe(&object)).unwrap();
                assert!(matches!(service.restore, RestoreState::Temporary(_)));
                assert_eq!(service.selected, Ok(false));
                assert_eq!(
                    rt.block_on(unrelated.observe(&object)).unwrap().selected,
                    Ok(true)
                );
                let (payload, _) = rt
                    .block_on(store.get_payload_by_key_with_stats(&object.key))
                    .unwrap();
                assert_eq!(
                    rt.block_on(studiofs_data::compression::decode_object_with_checksum(
                        payload
                    ))
                    .unwrap()
                    .0
                    .as_ref(),
                    data.as_slice()
                );
                // Leave the third selection unacknowledged while renewing a
                // different, already charged temporary restore at the source.
                next.compare_and_set(
                    &next.sample(TierTarget::Volume).unwrap(),
                    TierChange::HotQuota(std::num::NonZeroU64::new(8 * size)),
                )
                .unwrap();
                let claim = next
                    .compare_and_set(&next.sample(TierTarget::Volume).unwrap(), TierChange::Claim)
                    .unwrap()
                    .claimed
                    .unwrap();
                let fourth = Worker {
                    token: claim,
                    ..third
                };
                rt.block_on(fourth.cycle()).unwrap();
                let outstanding = next.sample(TierTarget::Volume).unwrap();
                assert_eq!(outstanding.pending().unwrap().object, oid + 3);
                let RestoreState::Temporary(deadline) = service.restore else {
                    unreachable!()
                };
                rt.block_on(adapter.restore(&object, 3, Some(deadline)))
                    .unwrap();
                rt.block_on(async {
                    tokio::time::timeout(Duration::from_secs(20), async {
                        loop {
                            let status = adapter.observe(&object).await.unwrap().restore;
                            if matches!(status, RestoreState::Temporary(until) if until > deadline)
                            {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(250)).await;
                        }
                    })
                    .await
                    .unwrap();
                });
                next.release_coordinator().unwrap();
                m.sync_metadata().unwrap();
                assert!(port.acquire_coordinator().unwrap());
                let restarted = Worker {
                    token: change(TierChange::Claim).claimed.unwrap(),
                    ..worker
                };
                let mixed = rt.block_on(restarted.cycle()).unwrap();
                eprintln!("{source} mixed={mixed:?}");
                assert_eq!(
                    (mixed.hot, mixed.pending, mixed.remote),
                    (8 * size, size, size)
                );
                assert_eq!(mixed.decision, Decision::Refresh);
                assert_eq!(mixed.unknown, 0, "no unknown key, one separately pending");
                let quiet = settle(&restarted);
                assert_eq!(quiet.hot, reference(&[2, 3]));
                assert_eq!(quiet.decision, Decision::Hold);
                let snapshots = studiofs_meta::open_remote_snapshot_backend(&fmt).unwrap();
                snapshots
                    .create_snapshot_v2(
                        SnapshotOrigin::Manual,
                        SnapshotRetention::manual(None).unwrap(),
                    )
                    .unwrap();
                change(TierChange::HotQuota(std::num::NonZeroU64::new(6 * size)));
                let blocked = Worker {
                    token: change(TierChange::Claim).claimed.unwrap(),
                    ..restarted
                };
                let pre = port.sample(TierTarget::Volume).unwrap();
                let constrained = rt.block_on(blocked.cycle()).unwrap();
                assert!(constrained.constrained);
                let post = port.sample(TierTarget::Volume).unwrap();
                assert!(
                    post.pending()
                        .is_none_or(|p| p.operation == studiofs_meta::tier::TierOperation::Protect)
                );
                assert_eq!(pre.receipts().len(), 3);
                assert_eq!(reference(&[2, 3]), 8 * size);
                port.release_coordinator().unwrap();
                return;
            }
            let drain = || Decision::Drain(object.encoded_len);
            assert_eq!(
                rt.block_on(worker.step(file.clone(), oid, drain()))
                    .unwrap(),
                Progress::Pending
            );
            let selected = rt.block_on(adapter.observe(&object)).unwrap();
            assert_eq!(selected.selected, Ok(true));
            peer.sync_metadata().unwrap();
            let next = peer.tier_policy_store().unwrap();
            match scenario {
                Scenario::Retained => {
                    let snapshots = studiofs_meta::open_remote_snapshot_backend(&fmt).unwrap();
                    snapshots
                        .create_snapshot_v2(
                            SnapshotOrigin::Manual,
                            SnapshotRetention::manual(None).unwrap(),
                        )
                        .unwrap();
                    peer.unlink(parent, b"b").unwrap();
                    peer.flush_metadata().unwrap();
                    peer.sync_metadata().unwrap();
                    assert!(peer.get_global_snapshot_pins().unwrap().contains(&oid));
                    assert!(matches!(next.sample(file.clone()), Err(TierError::Stale)));
                }
                Scenario::Moved => {
                    peer.rename(parent, b"b", ROOT_INO, b"moved").unwrap();
                    peer.flush_metadata().unwrap();
                    peer.sync_metadata().unwrap();
                    let moved = TierTarget::entry(
                        ROOT_INO,
                        b"moved",
                        peer.lookup(ROOT_INO, b"moved").unwrap().ino,
                    );
                    next.compare_and_set(
                        &next.sample(moved).unwrap(),
                        TierChange::Set(studiofs_meta::tier::TierChoice::Hot),
                    )
                    .unwrap();
                    assert!(matches!(next.sample(file.clone()), Err(TierError::Stale)));
                }
                Scenario::Hidden => {
                    peer.rename(ROOT_INO, b"project", ROOT_INO, b".project")
                        .unwrap();
                    peer.flush_metadata().unwrap();
                    peer.sync_metadata().unwrap();
                }
                _ => {
                    next.compare_and_set(
                        &next.sample(file.clone()).unwrap(),
                        TierChange::Set(studiofs_meta::tier::TierChoice::Hot),
                    )
                    .unwrap();
                }
            }
            port.release_coordinator().unwrap();
            assert!(next.acquire_coordinator().unwrap());
            let successor = next
                .compare_and_set(&next.sample(TierTarget::Volume).unwrap(), TierChange::Claim)
                .unwrap()
                .claimed
                .unwrap();
            assert!(
                rt.block_on(worker.step(file.clone(), oid, drain()))
                    .is_err()
            );
            let prior = next.sample(TierTarget::Volume).unwrap();
            let mut wrong = caps.clone();
            wrong.tag.as_mut().unwrap().key = "wrong".into();
            let mismatch = Worker {
                port: next,
                token: successor,
                store: &store,
                capabilities: wrong,
            };
            assert!(matches!(
                rt.block_on(mismatch.step(file.clone(), oid, Decision::Hold)),
                Err(studiofs_vfs::vfs::tier::dispatch::DispatchError::Control(
                    TierError::Stale
                ))
            ));
            assert_eq!(
                prior.pending(),
                next.sample(TierTarget::Volume).unwrap().pending()
            );
            assert_eq!(
                rt.block_on(adapter.observe(&object)).unwrap().selected,
                Ok(true)
            );
            let worker = Worker {
                store: &store,
                port: next,
                token: successor,
                capabilities: caps,
            };
            // Simulate a successor recovering after a late lifecycle completion.
            rt.block_on(async {
                tokio::time::timeout(Duration::from_secs(60), async {
                    while adapter.observe(&object).await.unwrap().placement
                        != Placement::Transitioned
                    {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                })
                .await
                .unwrap();
                let check_bytes = || async {
                    let (full, _) = store
                        .get_payload_by_key_with_stats(&object.key)
                        .await
                        .unwrap();
                    assert_eq!(
                        studiofs_data::compression::decode_object_with_checksum(full)
                            .await
                            .unwrap()
                            .0
                            .as_ref(),
                        data.as_slice()
                    );
                    assert_eq!(
                        store
                            .get_payload_range_by_key_with_stats(&object.key, 1001..4188)
                            .await
                            .unwrap()
                            .0
                            .as_ref(),
                        &data[1001..4188]
                    );
                };
                check_bytes().await;
                for _ in 0..2 {
                    assert_eq!(
                        worker
                            .step(file.clone(), oid, Decision::Hold)
                            .await
                            .unwrap(),
                        Progress::Pending
                    );
                }
                assert_eq!(
                    worker
                        .step(file.clone(), oid, Decision::Hold)
                        .await
                        .unwrap(),
                    Progress::NeedsRecall
                );
                let cold = adapter.observe(&object).await.unwrap();
                assert_eq!(cold.selected, Ok(false));
                assert_eq!(cold.restore, RestoreState::Absent);
                assert_eq!(unrelated.observe(&object).await.unwrap().selected, Ok(true));
                assert_eq!(
                    worker
                        .step(file.clone(), oid, Decision::RecallRoom(object.encoded_len))
                        .await
                        .unwrap(),
                    Progress::Pending
                );
                tokio::time::timeout(Duration::from_secs(30), async {
                    while !matches!(
                        worker
                            .step(file.clone(), oid, Decision::Hold)
                            .await
                            .unwrap(),
                        Progress::Temporary(_)
                    ) {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                    }
                })
                .await
                .unwrap();
                check_bytes().await;
            });
            next.release_coordinator().unwrap();
            return;
        }
        let snapshots = studiofs_meta::open_remote_snapshot_backend(&fmt).unwrap();
        snapshots
            .create_snapshot_v2(
                SnapshotOrigin::Manual,
                SnapshotRetention::manual(None).unwrap(),
            )
            .unwrap();
        assert!(matches!(
            port.qualify(&owner, token, oid),
            Err(TierError::Protected)
        ));
        port.release_coordinator().unwrap();
        return;
    }
    let _enter = rt.enter();
    let v = StudioVfs::new(
        m.clone(),
        &cfg,
        tmp.path().join("cache").to_str().unwrap(),
        64 << 20,
        32 << 20,
        VfsConfigRaw::default().validate().unwrap(),
    )
    .unwrap();
    let other = StudioVfs::new(
        peer.clone(),
        &cfg,
        tmp.path().join("other-cache").to_str().unwrap(),
        64 << 20,
        32 << 20,
        VfsConfigRaw::default().validate().unwrap(),
    )
    .unwrap();
    let query = |mount: &StudioVfs, name: &str, action, recursive, observe| {
        mount
            .tier_request(
                TierQuery {
                    root: name.as_bytes().to_vec(),
                    action,
                    recursive,
                    observe,
                    dry_run: false,
                    budget: 16,
                },
                &CancellationToken::new(),
            )
            .unwrap()
    };
    let run = |name: &str, action, recursive, observe| query(&v, name, action, recursive, observe);
    let show_peer = |name: &str| query(&other, name, TierAction::Show, false, false);
    assert!(show_peer("a").mapping.is_none());
    assert_eq!(
        m.logical_usage(&Default::default()).unwrap(),
        131072,
        "before tier events"
    );
    let shared = m.lookup(ROOT_INO, b"b").unwrap().ino;
    for mount in [&v, &other] {
        assert!(mount.read_cached_block(OBJECT).is_none());
        for (start, len) in [(1001, 3187), (0, 65536), (1001, 3187)] {
            let bytes = rt.block_on(mount.read(shared, start, len)).unwrap();
            assert_eq!(
                bytes.as_ref(),
                &data[start as usize..start as usize + len as usize]
            );
        }
        assert!(mount.read_cached_block(OBJECT).is_some());
    }
    assert_eq!(
        run(
            ".",
            TierAction::Configure(Some("archive".into())),
            false,
            false
        )
        .changed,
        1
    );
    assert_eq!(
        run("a", TierAction::Set("hot".into()), false, false).changed,
        1
    );
    assert_eq!(
        m.logical_usage(&Default::default()).unwrap(),
        131072,
        "after tier events"
    );
    let batch = run(".", TierAction::Set("cold".into()), true, false);
    assert_eq!((batch.changed, batch.protected), (2, 1), "{batch:?}");
    let report = run(".", TierAction::Show, true, true);
    assert_eq!(
        (report.objects, report.protected_objects),
        (1, 1),
        "{report:?}"
    );
    assert_eq!(report.encoded_bytes, Some(object.encoded_len), "{report:?}");
    assert_eq!(report.hot_bytes, None);
    assert!(report.movement.starts_with("unsupported"));
    peer.sync_metadata().unwrap();
    assert_eq!(peer.logical_usage(&Default::default()).unwrap(), 131072);
    assert_eq!(show_peer("a").choice, "hot");
    assert_eq!(show_peer("b").choice, "cold:archive");
    let narrow = show_peer("b");
    assert_eq!((narrow.objects, narrow.protected_objects), (1, 0));
    assert!(narrow.movement.starts_with("unsupported"));
    let port = m.tier_policy_store().unwrap();
    // A narrow path alone cannot see the other inode owning this same object.
    assert!(port.acquire_coordinator().unwrap());
    let target = TierTarget::entry(ROOT_INO, b"b", shared);
    port.compare_and_set(
        &port.sample(target.clone()).unwrap(),
        TierChange::Set(studiofs_meta::tier::TierChoice::Default),
    )
    .unwrap();
    port.compare_and_set(
        &port.sample(TierTarget::Volume).unwrap(),
        TierChange::HotQuota(std::num::NonZeroU64::new(512)),
    )
    .unwrap();
    let shared_token = port
        .compare_and_set(&port.sample(TierTarget::Volume).unwrap(), TierChange::Claim)
        .unwrap()
        .claimed
        .unwrap();
    let mut index = port
        .start_index(&port.sample(TierTarget::Volume).unwrap(), shared_token)
        .unwrap();
    while !port.index_page(&mut index).unwrap() {}
    let shared_key = index.next_key().unwrap().unwrap();
    assert_eq!((shared_key.object, shared_key.owner), (OBJECT, None));
    assert!(index.next_key().unwrap().is_none());
    assert!(matches!(
        port.qualify(&port.sample(target.clone()).unwrap(), shared_token, OBJECT),
        Err(TierError::Protected)
    ));
    port.release_coordinator().unwrap();
    port.compare_and_set(
        &port.sample(target).unwrap(),
        TierChange::Set(studiofs_meta::tier::TierChoice::Cold("archive".into())),
    )
    .unwrap();
    port.compare_and_set(
        &port.sample(TierTarget::Volume).unwrap(),
        TierChange::HotQuota(None),
    )
    .unwrap();
    let token = port
        .compare_and_set(&port.sample(TierTarget::Volume).unwrap(), TierChange::Claim)
        .unwrap()
        .claimed
        .unwrap();
    let sample = || {
        port.sample(TierTarget::entry(ROOT_INO, b"b", shared))
            .unwrap()
    };
    let stale = sample();
    port.validate(&stale, token).unwrap();
    peer.sync_metadata().unwrap();
    assert_eq!(
        query(&other, "a", TierAction::Set("cold".into()), false, false).changed,
        1
    );
    assert!(matches!(
        port.validate(&stale, token),
        Err(TierError::Stale)
    ));
    m.sync_metadata().unwrap();
    let current = sample();
    port.validate(&current, token).unwrap();
    assert!(m.get_global_snapshot_pins().unwrap().is_empty());
    let snapshots = studiofs_meta::open_remote_snapshot_backend(&fmt).unwrap();
    let cut = snapshots
        .create_snapshot_v2(
            SnapshotOrigin::Manual,
            SnapshotRetention::manual(None).unwrap(),
        )
        .unwrap();
    assert!(
        m.get_global_snapshot_pins().unwrap().contains(&OBJECT),
        "{source}: missing pinned payload"
    );
    // Characterize the current protocol. Re-evaluate the gate if this changes.
    port.validate(&current, token).unwrap();
    eprintln!(
        "{source} cut={} pinned={OBJECT} publication_token_valid=true",
        cut.cut.cut_version()
    );
    let pinned = run(".", TierAction::Show, true, true);
    assert_eq!((pinned.objects, pinned.protected_objects), (1, 0));
    assert!(pinned.movement.starts_with("unsupported"));
    assert_eq!(pinned.hot_bytes, None);
    assert_eq!(pinned.encoded_bytes, Some(object.encoded_len));
    assert!(peer.get_global_snapshot_pins().unwrap().contains(&OBJECT));
    // A cut may enter and leave protection between two planner samples.
    // Only this synthetic, unmaterialized cut exists. No remote artifact or
    // creation worker has been started. Deleting can still retain a pin.
    snapshots.delete_snapshot_v2(&cut.snapshot_id).unwrap();
    let deleting_pin = m.get_global_snapshot_pins().unwrap().contains(&OBJECT);
    assert_eq!(
        deleting_pin,
        peer.get_global_snapshot_pins().unwrap().contains(&OBJECT)
    );
    port.validate(&current, token).unwrap();
    eprintln!("{source} deleting pin={deleting_pin}");
    rt.block_on(async {
        let cleanup = m.snapshot_cleanup_store().unwrap();
        let worker = studiofs_meta::snapshot_ports::SnapshotWorkerId::new("tier-fixture").unwrap();
        let claim = cleanup
            .claim_next(&worker, Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claim.catalog.snapshot_id, cut.snapshot_id);
        let deleted = cleanup.finalize_deleted(&claim).await.unwrap();
        assert_eq!(
            deleted.lifecycle,
            studiofs_meta::snapshot::SnapshotLifecycle::Deleted
        );
    });
    assert!(!m.get_global_snapshot_pins().unwrap().contains(&OBJECT));
    assert!(!peer.get_global_snapshot_pins().unwrap().contains(&OBJECT));
    port.validate(&current, token).unwrap();
    let replacement = snapshots
        .create_snapshot_v2(
            SnapshotOrigin::Manual,
            SnapshotRetention::manual(None).unwrap(),
        )
        .unwrap();
    assert_ne!(replacement.snapshot_id, cut.snapshot_id);
    assert_eq!(replacement.cut.cut_version(), cut.cut.cut_version());
    assert!(m.get_global_snapshot_pins().unwrap().contains(&OBJECT));
    assert!(peer.get_global_snapshot_pins().unwrap().contains(&OBJECT));
    port.validate(&current, token).unwrap();
    eprintln!("{source} same cut, distinct snapshot IDs, pins true/false/true, token still valid");
    assert!(
        run(".", TierAction::Show, true, false)
            .movement
            .starts_with("unsupported")
    );
    // Even a one-byte planning target must not affect ordinary writes.
    let target = run(
        ".",
        TierAction::HotQuota(std::num::NonZeroU64::new(1)),
        false,
        false,
    );
    assert_eq!(target.hot_quota_bytes, Some(1));
    assert!(!target.automatic_placement);
    assert!(matches!(
        port.validate(&current, token),
        Err(TierError::Stale)
    ));
    peer.sync_metadata().unwrap();
    assert_eq!(show_peer("b").hot_quota_bytes, Some(1));
    let child = peer.create_file(ROOT_INO, b"fresh", 0, 0, 0o644).unwrap();
    let draft = show_peer("fresh");
    assert_eq!(draft.choice, "cold:archive");
    assert!(!draft.explicit);
    assert_eq!(draft.pending, 1);
    let fresh = &data[51..32179];
    assert_eq!(
        rt.block_on(other.write(child.ino, 0, fresh)).unwrap() as usize,
        fresh.len()
    );
    rt.block_on(other.fsync(child.ino, false)).unwrap();
    let pending = query(&other, "fresh", TierAction::Show, false, true);
    assert_eq!(pending.pending, 1);
    assert_eq!(pending.encoded_bytes, None);
    // No uploader was running while checking the local pending state.
    other.start().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let inherited = loop {
        peer.flush_metadata().unwrap();
        m.sync_metadata().unwrap();
        if m.lookup(ROOT_INO, b"fresh").is_ok() {
            let view = run("fresh", TierAction::Show, false, false);
            if view.objects == 1 {
                break view;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "peer did not observe published payload"
        );
        std::thread::sleep(Duration::from_millis(100));
    };
    assert_eq!(
        rt.block_on(v.read(child.ino, 37, 1031)).unwrap().as_ref(),
        &fresh[37..1068]
    );
    assert_eq!(
        rt.block_on(v.read(child.ino, 0, fresh.len() as u32))
            .unwrap()
            .as_ref(),
        fresh
    );
    assert_eq!(inherited.choice, "cold:archive");
    assert_eq!(inherited.hot_quota_bytes, Some(1));
    assert_eq!(inherited.hot_bytes, None);
    assert!(!inherited.automatic_placement);
    assert!(!inherited.explicit);
    assert!(m.get_global_snapshot_pins().unwrap().contains(&OBJECT));
    rt.block_on(other.shutdown(Duration::from_secs(5))).unwrap();
    // The global scans here are evidence from a three-file test volume only.
    // Never turn them into planner inputs or take a deletion claim.
    assert!(m.get_referenced_object_ids().unwrap().contains(&OBJECT));
    let usage = || m.logical_usage(&Default::default()).unwrap();
    assert_eq!(usage(), 131072 + fresh.len() as u128);
    v.unlink(ROOT_INO, b"a").unwrap();
    assert_eq!(usage(), 65536 + fresh.len() as u128);
    m.flush_metadata().unwrap();
    assert!(m.get_referenced_object_ids().unwrap().contains(&OBJECT));
    v.unlink(ROOT_INO, b"b").unwrap();
    assert_eq!(usage(), fresh.len() as u128);
    m.flush_metadata().unwrap();
    let paged = scenario == Scenario::Paged;
    let auto = matches!(scenario, Scenario::Auto | Scenario::Paged | Scenario::Park);
    #[cfg(feature = "shared-demand")]
    let auto = auto || scenario == Scenario::Recall;
    let mut fixture = vec![object.clone()];
    let names: &[u8] = if paged {
        b"bcdefghijklmnopqrstuvwxyz0123456789-~"
    } else if auto {
        b"bcdefghijk"
    } else {
        b"ab"
    };
    for (index, &letter) in names.iter().enumerate() {
        let name = &[letter];
        let duplicate = paged && letter == b'~';
        let oid = if duplicate {
            oid + 1
        } else if auto {
            oid + index as u64
        } else {
            oid
        };
        if auto && !duplicate && letter != b'b' {
            let other = rt.block_on(async {
                let store = DataStore::new(&cfg).unwrap();
                store
                    .tier_provider(Capabilities {
                        fresh: vec![FreshClass::Standard],
                        ..Default::default()
                    })
                    .unwrap()
                    .create_fresh(
                        &format_object_fragment_key(&fmt.data_prefix, oid, 0),
                        data.clone().into(),
                        "STANDARD",
                        CompressionPolicy::zstd_default(),
                    )
                    .await
                    .unwrap()
            });
            assert_eq!(other.encoded_len, object.encoded_len);
            fixture.push(other);
        }
        if solo && name == b"a" {
            continue;
        }
        assert!(matches!(
            m.lookup(ROOT_INO, name),
            Err(studiofs_meta::MetaError::EntryNotFound { .. })
        ));
    }
    eprintln!(
        "{source} after unlink, local protection={} combined protection={}",
        m.get_local_referenced_object_ids()
            .unwrap()
            .contains(&OBJECT),
        m.get_referenced_object_ids().unwrap().contains(&OBJECT)
    );
    assert!(m.get_global_snapshot_pins().unwrap().contains(&OBJECT));
    let retained = rt.block_on(async {
        DataStore::new(&cfg)
            .unwrap()
            .inspect_published_object(OBJECT)
            .await
            .unwrap()
    });
    assert_eq!(retained.payload.stfs_sha256, object.stfs_sha256);
    assert_eq!(retained.payload.encoded_len, object.encoded_len);
    // An independent overlay must invalidate observation even at the same size and epoch.
    let ino = child.ino;
    let changed = SliceRecord {
        slice_id: SliceId(2),
        order: SliceOrder(2),
        range: SliceRange::new(0, 4).unwrap(),
        payload: Some(PayloadRef::new_full(OBJECT + 1, 4)),
        payload_state: PayloadRefState::Published,
    };
    m.flush_regular_file_overlay_slices(ino, &[(ChunkId(0), vec![changed])])
        .unwrap();
    let dirty = run("fresh", TierAction::Show, false, true);
    assert_eq!(dirty.pending, 1);
    assert_eq!(dirty.encoded_bytes, None);
    rt.block_on(v.shutdown(Duration::from_secs(5))).unwrap();
}

#[cfg(feature = "shared-demand")]
#[test]
#[ignore = "dedicated loopback controllers and RustFS with transition rule"]
fn tier_pages_recall() {
    for key in ["STUDIOFS_TEST_PG_DSN", "STUDIOFS_TEST_REDIS_URL"] {
        contract(key, Scenario::Recall);
    }
}
