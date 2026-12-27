use std::{sync::Arc, time::Duration};
use studiofs_meta::engine::MetaFormat;
use studiofs_meta::redb_engine::RedbMetaEngine;
use studiofs_meta::schema::{FormatInfo, ROOT_INO, shared_metadata_config};
use studiofs_meta::shared_metadata::lifecycle::crypto::validate_volume_crypto_provisioning;

use studiofs_meta::{
    MetaEngine, MetaOpenOptions, connect_shared_metadata_admin, open_meta_engine_with_options,
};
use uuid::Uuid;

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

use studiofs_data::{
    DataStore, DataStoreConfig,
    object::format_object_fragment_key,
    store::tier::{Capabilities, FreshClass},
};
use studiofs_meta::{
    MetaEvent,
    engine::{MetaFsOps, MetaInodes, MetaNamespace},
    schema::*,
    trash::CompressionPolicy,
};
use studiofs_vfs::{
    StudioVfs, VfsConfigRaw,
    vfs::tier::{TierAction, TierQuery},
};
use tokio_util::sync::CancellationToken;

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
    let identity = validate_volume_crypto_provisioning(fmt.block_size, &fmt.encryption).unwrap();
    let id = rt
        .block_on(src.backend.create_volume(
            &fmt.name,
            &fmt.uuid,
            fmt.encryption.enabled,
            &identity,
        ))
        .unwrap();
    fmt.metadata = shared_metadata_config(&src.metadata_dsn, id);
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
                &format_object_fragment_key(&fmt.data_prefix, 11, 0),
                vec![9; 65536].into(),
                "STANDARD",
                CompressionPolicy::zstd_default(),
            )
            .await
            .unwrap()
    });
    for name in [b"a", b"b"] {
        let mut a = seed.create_file(ROOT_INO, name, 0, 0, 0o644).unwrap();
        a.size = 65536;
        a.committed_size = a.size;
        a.content_epoch = 1;
        a.committed_content_epoch = 1;
        let slice = SliceRecord {
            slice_id: SliceId(1),
            order: SliceOrder(1),
            range: SliceRange::new(0, 65536).unwrap(),
            payload: Some(PayloadRef::new_full(11, 65536)),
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
    rt.block_on(src.backend.seed_initial_metadata_state(
        id,
        &checkpoint,
        &serde_json::to_vec(&fmt).unwrap(),
    ))
    .unwrap();
    let m = client(&tmp.path().join("m"), &fmt, &checkpoint);
    m.sync_metadata().unwrap();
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
    let run = |name: &str, action, recursive, observe| {
        v.tier_request(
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
    // The checkpoint overlay mirrors base. An independent local overlay,
    // even with the same inode size and epoch, must invalidate observation.
    let ino = m.lookup(ROOT_INO, b"a").unwrap().ino;
    let changed = SliceRecord {
        slice_id: SliceId(2),
        order: SliceOrder(2),
        range: SliceRange::new(0, 4).unwrap(),
        payload: Some(PayloadRef::new_full(12, 4)),
        payload_state: PayloadRefState::Published,
    };
    m.flush_regular_file_overlay_slices(ino, &[(ChunkId(0), vec![changed])])
        .unwrap();
    let dirty = run("a", TierAction::Show, false, true);
    assert_eq!(dirty.pending, 1);
    assert_eq!(dirty.encoded_bytes, None);
    rt.block_on(v.shutdown(Duration::from_secs(5))).unwrap();
}
