//! Live two-client Redis mount/open/replication integration test (SFS-1168).
//!
//! Connects to `STUDIOFS_TEST_REDIS_URL` (loaded from env or `.env` without
//! printing credentials), initializes a fresh volume under an isolated key
//! prefix, opens two clients through `open_meta_engine_with_options`, and
//! verifies local-first read/write/flush/sync and foreign-apply authority
//! preservation.
//!
//! Run with:
//! `cargo test -p studiofs-meta --features redis --test redis_mount_live -- --ignored --nocapture`
#![cfg(all(feature = "postgres", feature = "redis"))]
#![forbid(unsafe_code)]

use std::time::Duration;

use studiofs_meta::engine::{MetaFormat, PgSyncLifecycle};
use studiofs_meta::redb_engine::RedbMetaEngine;
use studiofs_meta::redis_engine::bootstrap::{
    initialize_volume, install_layout_and_library, unlink_volume_keys,
};
use studiofs_meta::redis_engine::keyspace::{GlobalKeys, RedisKeyPrefix};
use studiofs_meta::redis_transport::{RedisEndpoint, RedisPool, RedisPoolConfig};
use studiofs_meta::schema::{
    FormatInfo, FormatInfoDataStore, MetadataBackend, MetadataConfig, RedisConfig,
};
use studiofs_meta::shared_metadata::lifecycle::crypto::validate_volume_crypto_provisioning;
use studiofs_meta::shared_metadata::types::RemoteCallContext;
use studiofs_meta::trash::VolumeSettings;
use studiofs_meta::types::ROOT_INO;
use studiofs_meta::{MetaOpenOptions, open_meta_engine_with_options};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

fn test_redis_url() -> String {
    let _ = dotenvy::dotenv();
    std::env::var("STUDIOFS_TEST_REDIS_URL")
        .expect("STUDIOFS_TEST_REDIS_URL must be set to run live Redis mount tests")
}

#[test]
#[ignore = "requires live Redis OSS >= 8.0.3 or Valkey >= 8.1.3 via STUDIOFS_TEST_REDIS_URL"]
fn redis_mount_two_clients_read_write_sync_and_local_first_invariants() {
    let redis_url = test_redis_url();
    let suffix = Uuid::new_v4().simple().to_string();
    let key_prefix = format!("sfs-m1168-{}", &suffix[..8]);
    let volume_name = format!("redis-mount-{}", &suffix[..8]);
    let volume_id = 1_i64;

    let format = redis_format(&volume_name, &redis_url, &key_prefix, volume_id);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build runtime");
    let endpoint = RedisEndpoint::parse(&redis_url).expect("parse redis url");
    let pool = rt
        .block_on(RedisPool::connect(
            endpoint,
            RedisPoolConfig::default(),
            &CancellationToken::new(),
        ))
        .expect("connect redis pool");
    let prefix = RedisKeyPrefix::new(&key_prefix).expect("valid prefix");
    let globals = GlobalKeys::new(&prefix);
    let ctx = RemoteCallContext::with_timeout(Duration::from_secs(30), CancellationToken::new());
    rt.block_on(install_layout_and_library(&pool, &globals, &ctx))
        .expect("install layout and library");

    let identity = validate_volume_crypto_provisioning(format.block_size, &format.encryption)
        .expect("crypto provisioning");
    let keys = rt
        .block_on(initialize_volume(
            &pool,
            &prefix,
            volume_id,
            &format,
            &VolumeSettings::default(),
            &identity,
            &ctx,
        ))
        .expect("initialize redis volume");

    let dir_a = TempDir::new().expect("tempdir a");
    let dir_b = TempDir::new().expect("tempdir b");
    let db_a = dir_a.path().join("meta.redb");
    let db_b = dir_b.path().join("meta.redb");

    // Seed local redb format info and root inode (simulating init + discover).
    seed_local(&db_a, &format);
    seed_local(&db_b, &format);

    let open_opts = MetaOpenOptions {
        background_poll: false,
        fresh_client: false,
        ..MetaOpenOptions::default()
    };
    let client_a = open_meta_engine_with_options(&db_a, open_opts).expect("open client A");
    let client_b = open_meta_engine_with_options(
        &db_b,
        MetaOpenOptions {
            background_poll: false,
            fresh_client: true,
            ..MetaOpenOptions::default()
        },
    )
    .expect("open client B");

    // Client A writes locally first (local-first: visible immediately on A before flush,
    // not yet visible on B). Use directories/symlinks because empty newly-created regular
    // files are intentionally local-only drafts until their payload is published.
    let dir_from_a = client_a
        .create_dir(ROOT_INO, b"dir-from-a", 1000, 1000, 0o755)
        .expect("client A create dir");
    assert_eq!(
        client_a.lookup(ROOT_INO, b"dir-from-a").unwrap().ino,
        dir_from_a.ino
    );
    assert!(client_b.lookup(ROOT_INO, b"dir-from-a").is_err());

    // Flush A -> Redis, then sync B -> observes A's directory and reaches Live.
    client_a.flush_metadata().expect("client A flush");
    client_b.sync_metadata().expect("client B sync");
    assert_eq!(
        client_b.pg_sync_status().lifecycle,
        PgSyncLifecycle::Live,
        "client B should reach Live after catch-up"
    );
    let seen_on_b = client_b
        .lookup(ROOT_INO, b"dir-from-a")
        .expect("client B should see client A's directory after sync");
    assert_eq!(seen_on_b.ino, dir_from_a.ino);

    // Local-first authority preservation: client B creates a local-only entry,
    // client A publishes a second entry, client B syncs and keeps its local entry
    // while also observing client A's second entry.
    let dir_from_b = client_b
        .create_dir(ROOT_INO, b"local-on-b", 1000, 1000, 0o755)
        .expect("client B create local dir");
    let link_from_a = client_a
        .create_symlink(ROOT_INO, b"second-from-a", b"dir-from-a", 1000, 1000)
        .expect("client A create symlink");
    client_a.flush_metadata().expect("client A second flush");
    client_b
        .sync_metadata()
        .expect("client B sync over local overlay");

    assert_eq!(
        client_b.lookup(ROOT_INO, b"local-on-b").unwrap().ino,
        dir_from_b.ino,
        "foreign apply must preserve newer local authority"
    );
    assert_eq!(
        client_b.lookup(ROOT_INO, b"second-from-a").unwrap().ino,
        link_from_a.ino
    );

    // Client B flushes its entry -> Client A syncs and observes it.
    client_b.flush_metadata().expect("client B flush");
    client_a.sync_metadata().expect("client A sync");
    assert_eq!(
        client_a.lookup(ROOT_INO, b"local-on-b").unwrap().ino,
        dir_from_b.ino
    );

    // Snapshot mount store is wired on Redis (smount support).
    assert!(client_a.snapshot_mount_store().is_some());

    // Clean shutdown.
    client_a.prepare_for_close().expect("close client A");
    client_b.prepare_for_close().expect("close client B");

    // Cleanup Redis keys for this isolated test prefix.
    let _ = rt.block_on(unlink_volume_keys(&pool, &keys, &ctx));
}

fn redis_format(
    volume_name: &str,
    redis_url: &str,
    key_prefix: &str,
    volume_id: i64,
) -> FormatInfo {
    let mut format = FormatInfo::new(
        volume_name.to_owned(),
        Uuid::new_v4().to_string(),
        FormatInfoDataStore {
            bucket: "studiofs-test".to_owned(),
            endpoint: "http://127.0.0.1:9000".to_owned(),
            region: "us-east-1".to_owned(),
            access_key: "test-ak".to_owned(),
            secret_key: "test-sk".to_owned(),
        },
        4,
    )
    .expect("format info");
    format.metadata = MetadataConfig {
        backend: MetadataBackend::RedisCompatible,
        postgres: None,
        redis: Some(RedisConfig {
            url: redis_url.to_owned(),
            volume_id,
            key_prefix: key_prefix.to_owned(),
        }),
        remote: None,
    };
    format
}

fn seed_local(db: &std::path::Path, format: &FormatInfo) {
    use studiofs_meta::engine::MetaInodes;
    let root_attr = studiofs_meta::types::InodeAttr::new_dir(ROOT_INO, ROOT_INO, 0, 0, 0o755);
    let redb = RedbMetaEngine::open(db).expect("open redb");
    redb.set_format_info(format).expect("set format");
    redb.set_attr(&root_attr).expect("seed root");
}

fn deferred_open_options() -> MetaOpenOptions {
    MetaOpenOptions {
        background_poll: false,
        fresh_client: false,
        defer_remote_startup_probes: true,
        ..MetaOpenOptions::default()
    }
}

/// A persisted Redis volume opens local-first while the server is down: the
/// deferred startup must not touch the network (port 1 refuses connections).
#[test]
fn redis_volume_opens_offline_with_deferred_probes() {
    let dir = TempDir::new().expect("tempdir");
    let db = dir.path().join("meta.redb");
    let format = redis_format("redis-offline", "redis://127.0.0.1:1", "sfs-offline", 1);
    seed_local(&db, &format);

    let engine = open_meta_engine_with_options(&db, deferred_open_options())
        .expect("deferred open must not need Redis");
    assert_eq!(engine.get_attr(ROOT_INO).expect("local root").ino, ROOT_INO);
    engine.prepare_for_close().expect("close offline engine");
}

/// After a deferred open, the first remote read/publish re-checks the Redis
/// layout and library and refuses a mismatch; once the layout matches again,
/// the next attempt revalidates and proceeds.
#[test]
#[ignore = "requires live Redis OSS >= 8.0.3 or Valkey >= 8.1.3 via STUDIOFS_TEST_REDIS_URL"]
fn redis_deferred_open_revalidates_layout_before_remote_use() {
    let redis_url = test_redis_url();
    let suffix = Uuid::new_v4().simple().to_string();
    let key_prefix = format!("sfs-l1168-{}", &suffix[..8]);
    let volume_id = 1_i64;
    let format = redis_format(
        &format!("redis-layout-{}", &suffix[..8]),
        &redis_url,
        &key_prefix,
        volume_id,
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build runtime");
    let endpoint = RedisEndpoint::parse(&redis_url).expect("parse redis url");
    let pool = rt
        .block_on(RedisPool::connect(
            endpoint,
            RedisPoolConfig::default(),
            &CancellationToken::new(),
        ))
        .expect("connect redis pool");
    let prefix = RedisKeyPrefix::new(&key_prefix).expect("valid prefix");
    let globals = GlobalKeys::new(&prefix);
    let ctx = RemoteCallContext::with_timeout(Duration::from_secs(30), CancellationToken::new());
    rt.block_on(install_layout_and_library(&pool, &globals, &ctx))
        .expect("install layout and library");
    let identity = validate_volume_crypto_provisioning(format.block_size, &format.encryption)
        .expect("crypto provisioning");
    let keys = rt
        .block_on(initialize_volume(
            &pool,
            &prefix,
            volume_id,
            &format,
            &VolumeSettings::default(),
            &identity,
            &ctx,
        ))
        .expect("initialize redis volume");

    let dir = TempDir::new().expect("tempdir");
    let db = dir.path().join("meta.redb");
    seed_local(&db, &format);
    let engine =
        open_meta_engine_with_options(&db, deferred_open_options()).expect("deferred open");

    // An unknown component makes this prefix's layout registry incompatible.
    let mut tamper = redis::cmd("HSET");
    tamper
        .arg(&globals.layout)
        .arg("sfs-1168-foreign-component")
        .arg("1");
    rt.block_on(pool.query::<i64>(&tamper, &CancellationToken::new()))
        .expect("tamper layout");
    let error = engine
        .sync_metadata()
        .expect_err("sync must refuse a mismatched Redis layout");
    assert!(
        error.to_string().contains("layout"),
        "unexpected sync error: {error}"
    );
    engine
        .flush_metadata()
        .expect_err("publication must refuse a mismatched Redis layout");

    let mut restore = redis::cmd("HDEL");
    restore
        .arg(&globals.layout)
        .arg("sfs-1168-foreign-component");
    rt.block_on(pool.query::<i64>(&restore, &CancellationToken::new()))
        .expect("restore layout");
    engine
        .sync_metadata()
        .expect("sync revalidates and proceeds once the layout matches");

    engine.prepare_for_close().expect("close engine");
    let _ = rt.block_on(unlink_volume_keys(&pool, &keys, &ctx));
}
