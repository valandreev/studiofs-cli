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

fn client(path: &std::path::Path, format: &FormatInfo, checkpoint: &[u8]) -> Arc<dyn MetaEngine> {
    let fresh = !path.exists();
    if fresh {
        let m = RedbMetaEngine::open(path).unwrap();
        m.set_format_info(format).unwrap();
        m.import_serving_checkpoint_bytes(checkpoint).unwrap();
    }
    open_meta_engine_with_options(
        path,
        MetaOpenOptions {
            background_poll: false,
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
        contract(key)
    }
}

fn contract(source: &str) {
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
                &format_object_fragment_key(&fmt.data_prefix, OBJECT, 0),
                data.clone().into(),
                "STANDARD",
                CompressionPolicy::zstd_default(),
            )
            .await
            .unwrap()
    });
    for name in [b"a", b"b"] {
        let mut a = seed
            .create_file_with_ino((1 << 39) | u64::from(name[0]), ROOT_INO, name, 0, 0, 0o644)
            .unwrap();
        a.size = 65536;
        a.committed_size = a.size;
        a.content_epoch = 1;
        a.committed_content_epoch = 1;
        let slice = SliceRecord {
            slice_id: SliceId(1),
            order: SliceOrder(1),
            range: SliceRange::new(0, 65536).unwrap(),
            payload: Some(PayloadRef::new_full(OBJECT, 65536)),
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
    let m = client(&tmp.path().join("m"), &fmt, &checkpoint);
    m.sync_metadata().unwrap();
    let peer = client(&tmp.path().join("peer"), &fmt, &checkpoint);
    peer.sync_metadata().unwrap();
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
    for name in [b"a", b"b"] {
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
