//! Dedicated disposable loopback controllers only. No object service required.
#![cfg(all(feature = "postgres", feature = "redis"))]

use std::{sync::Arc, time::Duration};
use studiofs_meta::engine::MetaFormat;
use studiofs_meta::redb_engine::RedbMetaEngine;
use studiofs_meta::schema::{FormatInfo, ROOT_INO, shared_metadata_config};
use studiofs_meta::shared_metadata::admin::{
    SharedCounterView, SharedEventView, SharedVolumeExport, SharedVolumeRestore,
    SharedVolumeRestoreRows,
};
use studiofs_meta::shared_metadata::lifecycle::crypto::validate_volume_crypto_provisioning;
use studiofs_meta::tier::{TierChange, TierChoice, TierError, TierOperation, TierTarget};
use studiofs_meta::{
    MetaEngine, MetaOpenOptions, connect_shared_metadata_admin, open_meta_engine_with_options,
};
use uuid::Uuid;

struct Rows(SharedVolumeExport);
impl SharedVolumeRestoreRows for Rows {
    fn counters(&self) -> Box<dyn ExactSizeIterator<Item = SharedCounterView<'_>> + Send + '_> {
        Box::new(self.0.counters.iter().map(|c| SharedCounterView {
            name: &c.name,
            value: c.value,
        }))
    }
    fn events(&self) -> Box<dyn ExactSizeIterator<Item = SharedEventView<'_>> + Send + '_> {
        Box::new(self.0.events.iter().map(|e| SharedEventView {
            batch_version: e.batch_version,
            event_type: &e.event_type,
            event_payload: &e.event_payload,
            client_id: e.client_id.as_deref(),
            client_timestamp: e.client_timestamp,
        }))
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

fn contract(source: &str, target: &str) {
    let rt = tokio::runtime::Builder::new_current_thread()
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
    assert!(studiofs_meta::engine::MetaEngineCore::tier_policy_store(&seed).is_none());
    seed.init_root(0, 0).unwrap();
    let checkpoint = seed.export_serving_checkpoint_bytes().unwrap();
    rt.block_on(src.backend.seed_initial_metadata_state(
        id,
        &checkpoint,
        &serde_json::to_vec(&fmt).unwrap(),
    ))
    .unwrap();
    let a = client(&tmp.path().join("a"), &fmt, &checkpoint);
    let path = tmp.path().join("b");
    let b = client(&path, &fmt, &checkpoint);
    let ta = a.tier_policy_store().expect("shared tier port");
    let tb = b.tier_policy_store().unwrap();
    let left = ta.sample(TierTarget::Volume).unwrap();
    let right = tb.sample(TierTarget::Volume).unwrap();
    ta.compare_and_set(&left, TierChange::Configure(Some("archive".into())))
        .unwrap();
    assert!(matches!(
        tb.compare_and_set(&right, TierChange::Configure(Some("other".into()))),
        Err(TierError::Stale)
    ));
    b.sync_metadata().unwrap();
    let v = tb.sample(TierTarget::Volume).unwrap();
    assert_eq!(v.mapping(), Some("archive"));
    assert_eq!(v.hot_quota(), None);
    let soft_target = std::num::NonZeroU64::new(6_000_000_000_000);
    tb.compare_and_set(&v, TierChange::HotQuota(soft_target))
        .unwrap();
    assert!(matches!(
        ta.compare_and_set(
            &ta.sample(TierTarget::Volume).unwrap(),
            TierChange::HotQuota(None)
        ),
        Err(TierError::Stale)
    ));
    let configured = tb.sample(TierTarget::Volume).unwrap();
    assert_eq!(configured.hot_quota(), soft_target);
    let receipt = tb.compare_and_set(&configured, TierChange::Claim).unwrap();
    let claimed = tb.sample(TierTarget::Volume).unwrap();
    assert_eq!(receipt.revision, claimed.volume_revision());
    let token = receipt.claimed.unwrap();
    tb.validate(&claimed, token).unwrap();
    a.sync_metadata().unwrap();
    ta.compare_and_set(
        &ta.sample(TierTarget::Volume).unwrap(),
        TierChange::HotQuota(None),
    )
    .unwrap();
    assert!(matches!(
        tb.validate(&claimed, token),
        Err(TierError::Stale)
    ));
    let cleared = ta.sample(TierTarget::Volume).unwrap();
    assert_eq!(cleared.hot_quota(), None);
    assert!(matches!(
        ta.validate(&cleared, token),
        Err(TierError::Stale)
    ));
    ta.compare_and_set(&cleared, TierChange::HotQuota(soft_target))
        .unwrap();
    b.sync_metadata().unwrap();
    let new_token = tb
        .compare_and_set(&tb.sample(TierTarget::Volume).unwrap(), TierChange::Claim)
        .unwrap()
        .claimed
        .unwrap();
    let renewed = tb.sample(TierTarget::Volume).unwrap();
    tb.validate(&renewed, new_token).unwrap();
    a.sync_metadata().unwrap();
    ta.compare_and_set(&ta.sample(TierTarget::Volume).unwrap(), TierChange::Claim)
        .unwrap();
    assert!(matches!(
        tb.validate(&renewed, new_token),
        Err(TierError::Stale)
    ));
    ta.compare_and_set(
        &ta.sample(TierTarget::Root).unwrap(),
        TierChange::Set(TierChoice::Hot),
    )
    .unwrap();
    b.sync_metadata().unwrap();
    let mut file = b.create_file(ROOT_INO, b"payload", 0, 0, 0o644).unwrap();
    let file_key = TierTarget::entry(ROOT_INO, b"payload", file.ino);
    file.content_epoch = 1;
    file.committed_content_epoch = 1;
    b.set_attr(&file).unwrap();
    b.flush_metadata().unwrap();
    a.sync_metadata().unwrap();
    let published = ta.sample(file_key.clone()).unwrap();
    assert_eq!(
        tb.sample(file_key.clone()).unwrap().published_epoch(),
        Some(1)
    );
    assert_eq!(published.published_epoch(), Some(1));
    assert!(ta.published_objects(&published, 8).unwrap().is_empty());
    assert_eq!(published.choice(), Some(&TierChoice::Hot));
    // Closed metadata fixture. This synthetic payload has no provider authority.
    let make = |s: &studiofs_meta::tier::TierSnapshot| {
        s.intent(
            91,
            728.try_into().unwrap(),
            [1; 32],
            [2; 32],
            TierOperation::Select,
        )
    };
    assert!(matches!(make(&published), Err(TierError::Protected)));
    ta.compare_and_set(&published, TierChange::Set(TierChoice::Default))
        .unwrap();
    let claim = |port: &dyn studiofs_meta::tier::TierPolicyStore| {
        port.compare_and_set(&port.sample(TierTarget::Volume).unwrap(), TierChange::Claim)
            .unwrap()
            .claimed
            .unwrap()
    };
    let first = claim(ta);
    let intent = make(&ta.sample(file_key.clone()).unwrap()).unwrap();
    let operation_id = intent.id;
    assert!(
        matches!(
            ta.compare_and_set(
                &ta.sample(TierTarget::Volume).unwrap(),
                TierChange::Begin(first, Box::new(intent.clone()))
            ),
            Err(TierError::Stale)
        ),
        "a token alone is not an exclusive lease"
    );
    assert!(ta.acquire_coordinator().unwrap());
    assert!(!tb.acquire_coordinator().unwrap());
    ta.check_coordinator().unwrap();
    assert!(tb.check_coordinator().is_err());
    let start = ta
        .compare_and_set(
            &ta.sample(TierTarget::Volume).unwrap(),
            TierChange::Begin(first, Box::new(intent.clone())),
        )
        .unwrap();
    assert!(start.claimed.is_none());
    b.sync_metadata().unwrap();
    let observed = tb.sample(TierTarget::Volume).unwrap();
    assert_eq!(observed.pending(), Some(&intent));
    assert!(
        tb.compare_and_set(&observed, TierChange::Begin(first, Box::new(intent)))
            .is_err()
    );
    tb.compare_and_set(
        &tb.sample(file_key.clone()).unwrap(),
        TierChange::Set(TierChoice::Hot),
    )
    .unwrap();
    ta.release_coordinator().unwrap();
    assert!(tb.acquire_coordinator().unwrap());
    let successor = claim(tb);
    let advance = |token, op| TierChange::Reconcile(token, operation_id, op);
    assert!(
        ta.compare_and_set(
            &ta.sample(TierTarget::Volume).unwrap(),
            advance(first, None)
        )
        .is_err()
    );
    let current = tb.sample(TierTarget::Volume).unwrap();
    assert!(tb.compare_and_set(&current, advance(first, None)).is_err());
    assert!(
        tb.compare_and_set(&current, advance(successor, Some(TierOperation::Restore)))
            .is_err()
    );
    tb.compare_and_set(&current, advance(successor, Some(TierOperation::Protect)))
        .unwrap();
    tb.release_coordinator().unwrap();
    a.sync_metadata().unwrap();
    file.content_epoch = 2;
    file.committed_content_epoch = 2;
    b.set_attr(&file).unwrap();
    assert_eq!(
        tb.sample(file_key.clone()).unwrap().published_epoch(),
        None,
        "local epoch is ahead of the shared base"
    );
    b.flush_metadata().unwrap();
    a.sync_metadata().unwrap();
    assert_eq!(ta.sample(file_key).unwrap().published_epoch(), Some(2));
    assert!(ta.published_objects(&published, 8).is_err());
    let d = b.create_dir(ROOT_INO, b"child", 0, 0, 0o755).unwrap();
    let pending = tb
        .sample(TierTarget::entry(ROOT_INO, b"child", d.ino))
        .unwrap();
    assert!(
        tb.compare_and_set(&pending, TierChange::Set(TierChoice::Default))
            .is_err(),
        "cannot publish policy before the child"
    );
    b.flush_metadata().unwrap();
    a.sync_metadata().unwrap();
    let child = TierTarget::entry(ROOT_INO, b"child", d.ino);
    let inherited = ta.sample(child.clone()).unwrap();
    assert_eq!(inherited.choice(), Some(&TierChoice::Hot));
    assert!(!inherited.explicit());
    ta.compare_and_set(
        &inherited,
        TierChange::Set(TierChoice::Cold("archive".into())),
    )
    .unwrap();
    // A legacy-shaped writer changes ordinary inode state without policy APIs.
    b.set_xattr(d.ino, b"user.ordinary", b"value", 0).unwrap();
    b.rename(ROOT_INO, b"child", ROOT_INO, b"renamed").unwrap();
    b.flush_metadata().unwrap();
    b.sync_metadata().unwrap();
    b.prepare_for_close().unwrap();
    drop(b);
    let b = client(&path, &fmt, &checkpoint);
    b.sync_metadata().unwrap();
    let renamed = TierTarget::entry(ROOT_INO, b"renamed", d.ino);
    let check = |engine: &dyn MetaEngine| {
        let t = engine.tier_policy_store().unwrap();
        let row = t.sample(renamed.clone()).unwrap();
        assert_eq!(row.choice(), Some(&TierChoice::Cold("archive".into())));
        assert!(row.explicit());
        assert_eq!(row.hot_quota(), soft_target);
        let pending = row.pending().unwrap();
        assert_eq!(pending.id, operation_id);
        assert_eq!(pending.operation, TierOperation::Protect);
        assert_eq!(row.revision(), 2);
        assert_eq!(
            engine.get_xattr(d.ino, b"user.ordinary").unwrap().unwrap(),
            b"value"
        );
    };
    check(b.as_ref());
    b.prepare_for_close().unwrap();
    a.prepare_for_close().unwrap();
    drop((a, b));
    let mut rows = Rows(rt.block_on(src.backend.export_volume(id)).unwrap());
    assert!(
        rows.0.volume_protocol.epoch > 0,
        "portable dumps require a positive epoch"
    );
    let mut dst = rt
        .block_on(connect_shared_metadata_admin(&url(target)))
        .unwrap();
    rt.block_on(dst.backend.provision_schema()).unwrap();
    fmt.metadata = shared_metadata_config(&dst.metadata_dsn, 0);
    rows.0.state.format_info = serde_json::to_vec(&fmt).unwrap();
    let restored = rt
        .block_on(dst.backend.restore_volume(SharedVolumeRestore {
            name: &fmt.name,
            uuid: &fmt.uuid,
            block_size: rows.0.volume.block_size,
            state: rows.0.state.view(),
            volume_protocol: &rows.0.volume_protocol,
            rows: &rows,
            lease_renew_interval: Duration::from_secs(5),
        }))
        .unwrap();
    fmt.metadata = shared_metadata_config(&dst.metadata_dsn, restored);
    let loaded = client(&tmp.path().join("loaded"), &fmt, &rows.0.state.checkpoint);
    loaded.sync_metadata().unwrap();
    check(loaded.as_ref());
    let port = loaded.tier_policy_store().unwrap();
    assert!(port.acquire_coordinator().unwrap());
    let recovery = claim(port);
    for op in [Some(TierOperation::Restore), None] {
        port.compare_and_set(
            &port.sample(TierTarget::Volume).unwrap(),
            advance(recovery, op),
        )
        .unwrap();
    }
    assert!(port.sample(TierTarget::Volume).unwrap().pending().is_none());
    port.release_coordinator().unwrap();
    loaded.prepare_for_close().unwrap();
    drop(loaded);
    rt.block_on(dst.backend.close()).unwrap();
    rt.block_on(src.backend.close()).unwrap();
}

#[test]
#[ignore = "requires isolated loopback PostgreSQL and Valkey"]
fn tier_policy_postgres_to_valkey() {
    contract("STUDIOFS_TEST_PG_DSN", "STUDIOFS_TEST_REDIS_URL")
}
#[test]
#[ignore = "requires isolated loopback PostgreSQL and Valkey"]
fn tier_policy_valkey_to_postgres() {
    contract("STUDIOFS_TEST_REDIS_URL", "STUDIOFS_TEST_PG_DSN")
}
