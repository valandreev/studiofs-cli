//! Live two-client Redis mount/open/replication integration test.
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

use std::path::Path;
use std::time::Duration;

use studiofs_meta::engine::{MetaFormat, PgSyncLifecycle};
use studiofs_meta::redb_engine::RedbMetaEngine;
use studiofs_meta::redis_engine::bootstrap::{initialize_volume, install_layout_and_library};
use studiofs_meta::redis_engine::keyspace::{GlobalKeys, RedisKeyPrefix, VolumeKeys};
use studiofs_meta::redis_engine::replay::read_head_state;
use studiofs_meta::redis_transport::{RedisEndpoint, RedisPool, RedisPoolConfig};
use studiofs_meta::schema::{
    FormatInfo, FormatInfoDataStore, MetadataBackend, MetadataConfig, RedisConfig,
};
use studiofs_meta::shared_metadata::lifecycle::crypto::validate_volume_crypto_provisioning;
use studiofs_meta::shared_metadata::types::RemoteCallContext;
use studiofs_meta::trash::VolumeSettings;
use studiofs_meta::types::ROOT_INO;
use studiofs_meta::{MetaEngine, MetaOpenOptions, open_meta_engine_with_options};
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

fn test_redis_url() -> String {
    let _ = dotenvy::dotenv();
    std::env::var("STUDIOFS_TEST_REDIS_URL")
        .expect("STUDIOFS_TEST_REDIS_URL must be set to run live Redis mount tests")
}

/// A freshly initialized Redis volume under an isolated key prefix. Dropping it,
/// including during a panic, unlinks every key under that prefix.
struct LiveVolume {
    rt: tokio::runtime::Runtime,
    pool: RedisPool,
    key_prefix: String,
    globals: GlobalKeys,
    keys: VolumeKeys,
    format: FormatInfo,
    ctx: RemoteCallContext,
}

impl LiveVolume {
    fn new(tag: &str) -> Self {
        let redis_url = test_redis_url();
        let suffix = Uuid::new_v4().simple().to_string();
        let key_prefix = format!("sfs-{tag}1168-{}", &suffix[..8]);
        let volume_id = 1_i64;
        let format = redis_format(
            &format!("redis-{tag}-{}", &suffix[..8]),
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
        let ctx =
            RemoteCallContext::with_timeout(Duration::from_secs(30), CancellationToken::new());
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
        Self {
            rt,
            pool,
            key_prefix,
            globals,
            keys,
            format,
            ctx,
        }
    }

    fn head_version(&self) -> i64 {
        self.rt
            .block_on(read_head_state(&self.pool, &self.keys, &self.ctx))
            .expect("read redis head")
            .head_version
    }

    /// The `gc:uploads` state of `object_id`, or `None` without a record.
    fn upload_state(&self, object_id: u64) -> Option<String> {
        let mut cmd = redis::cmd("HGET");
        cmd.arg(&self.keys.gc_uploads).arg(object_id);
        let raw: Option<String> = self
            .rt
            .block_on(self.pool.query(&cmd, &CancellationToken::new()))
            .expect("read gc:uploads");
        raw.map(|raw| {
            let doc: serde_json::Value = serde_json::from_str(&raw).expect("gc:uploads JSON");
            doc["state"].as_str().expect("upload state").to_owned()
        })
    }

    fn is_gc_candidate(&self, object_id: u64) -> bool {
        let mut cmd = redis::cmd("ZSCORE");
        cmd.arg(&self.keys.gc_cand).arg(object_id);
        let score: Option<f64> = self
            .rt
            .block_on(self.pool.query(&cmd, &CancellationToken::new()))
            .expect("read gc:cand");
        score.is_some()
    }

    /// Every key under this test's prefix, dynamic and `{global}` keys included.
    fn prefix_keys(&self) -> Result<Vec<String>, String> {
        scan_prefix_keys(&self.rt, &self.pool, &self.key_prefix)
    }
}

/// Scans every key under `key_prefix`. Prefix characters are never glob
/// metacharacters (`RedisKeyPrefix::new`), so the pattern matches only this prefix.
fn scan_prefix_keys(
    rt: &tokio::runtime::Runtime,
    pool: &RedisPool,
    key_prefix: &str,
) -> Result<Vec<String>, String> {
    let mut keys = Vec::new();
    let mut cursor = "0".to_owned();
    loop {
        let mut scan = redis::cmd("SCAN");
        scan.arg(&cursor)
            .arg("MATCH")
            .arg(format!("{key_prefix}:*"))
            .arg("COUNT")
            .arg(1000);
        let (next, batch): (String, Vec<String>) = rt
            .block_on(pool.query(&scan, &CancellationToken::new()))
            .map_err(|error| error.to_string())?;
        keys.extend(batch);
        if next == "0" {
            return Ok(keys);
        }
        cursor = next;
    }
}

impl Drop for LiveVolume {
    fn drop(&mut self) {
        // Best effort: a panic here during an earlier test panic would abort the
        // process and hide the original failure.
        let Ok(keys) = self.prefix_keys() else {
            return;
        };
        for batch in keys.chunks(500) {
            let mut unlink = redis::cmd("UNLINK");
            unlink.arg(batch);
            let _ = self
                .rt
                .block_on(self.pool.query::<i64>(&unlink, &CancellationToken::new()));
        }
    }
}

fn eager_open_options(fresh_client: bool) -> MetaOpenOptions {
    MetaOpenOptions {
        background_poll: false,
        fresh_client,
        ..MetaOpenOptions::default()
    }
}

#[test]
#[ignore = "requires live Redis OSS >= 8.0.3 or Valkey >= 8.1.3 via STUDIOFS_TEST_REDIS_URL"]
fn redis_mount_two_clients_read_write_sync_and_local_first_invariants() {
    let live = LiveVolume::new("m");
    let dir_a = TempDir::new().expect("tempdir a");
    let dir_b = TempDir::new().expect("tempdir b");
    let db_a = dir_a.path().join("meta.redb");
    let db_b = dir_b.path().join("meta.redb");

    // Seed local redb format info and root inode (simulating init + discover).
    seed_local(&db_a, &live.format);
    seed_local(&db_b, &live.format);

    let client_a =
        open_meta_engine_with_options(&db_a, eager_open_options(false)).expect("open client A");
    let client_b =
        open_meta_engine_with_options(&db_b, eager_open_options(true)).expect("open client B");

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

    // Local-first authority on a real conflict: both clients change the mode of
    // the same directory. B's change is newer local state that has not been
    // published, so applying A's published change must not overwrite it.
    let set_mode = |engine: &dyn MetaEngine, mode: u16| {
        let mut attr = engine.get_attr(dir_from_a.ino).expect("dir attr");
        attr.mode = (attr.mode & !0o7777) | mode;
        engine.set_attr(&attr).expect("set dir mode");
    };
    let mode_of = |engine: &dyn MetaEngine| engine.get_attr(dir_from_a.ino).unwrap().mode & 0o7777;
    set_mode(client_b.as_ref(), 0o700);
    set_mode(client_a.as_ref(), 0o750);
    let link_from_a = client_a
        .create_symlink(ROOT_INO, b"second-from-a", b"dir-from-a", 1000, 1000)
        .expect("client A create symlink");
    client_a.flush_metadata().expect("client A second flush");
    client_b
        .sync_metadata()
        .expect("client B sync over local overlay");

    assert_eq!(
        mode_of(client_b.as_ref()),
        0o700,
        "foreign apply must preserve newer local authority"
    );
    assert_eq!(
        client_b.lookup(ROOT_INO, b"second-from-a").unwrap().ino,
        link_from_a.ino
    );

    // Client B publishes its change last -> Client A syncs and adopts it.
    client_b.flush_metadata().expect("client B flush");
    client_a.sync_metadata().expect("client A sync");
    assert_eq!(mode_of(client_a.as_ref()), 0o700);

    // Snapshot mount store is wired on Redis (smount support).
    assert!(client_a.snapshot_mount_store().is_some());

    // Clean shutdown.
    client_a.prepare_for_close().expect("close client A");
    client_b.prepare_for_close().expect("close client B");
}

/// A batch that committed on Redis while the local flush record was lost
/// (process died between the two) is republished as a state-equal batch, as
/// on PostgreSQL. The slot binding read from server `client:ack` must keep
/// publication working, and a peer replaying both batches must converge.
#[test]
#[ignore = "requires live Redis OSS >= 8.0.3 or Valkey >= 8.1.3 via STUDIOFS_TEST_REDIS_URL"]
fn redis_batch_committed_before_local_flush_record_republishes_and_converges() {
    let live = LiveVolume::new("d");
    let dir = TempDir::new().expect("tempdir");
    let db = dir.path().join("meta.redb");
    let unflushed = dir.path().join("unflushed.redb");
    let peer_db = dir.path().join("peer.redb");
    seed_local(&db, &live.format);
    seed_local(&peer_db, &live.format);

    // Reserve and persist the client slot, then journal one unflushed mutation.
    let engine = open_meta_engine_with_options(&db, eager_open_options(false)).expect("open");
    engine.flush_metadata().expect("initial flush");
    engine
        .create_dir(ROOT_INO, b"crash-dir", 1000, 1000, 0o755)
        .expect("create dir");
    engine.prepare_for_close().expect("close");
    drop(engine);
    std::fs::copy(&db, &unflushed).expect("save unflushed redb");

    // Publish the batch, then roll redb back to before the flush record.
    let engine = open_meta_engine_with_options(&db, eager_open_options(false)).expect("reopen");
    engine.flush_metadata().expect("publish crash-dir");
    engine.prepare_for_close().expect("close");
    drop(engine);
    let published_head = live.head_version();
    std::fs::copy(&unflushed, &db).expect("restore unflushed redb");

    let engine =
        open_meta_engine_with_options(&db, eager_open_options(false)).expect("reopen after crash");
    engine.flush_metadata().expect("flush after crash");
    engine
        .create_dir(ROOT_INO, b"after-crash", 1000, 1000, 0o755)
        .expect("create dir after crash");
    engine
        .flush_metadata()
        .expect("publication keeps working after the republish");
    assert!(live.head_version() > published_head);

    let peer = open_meta_engine_with_options(&peer_db, eager_open_options(true)).expect("peer");
    peer.sync_metadata().expect("peer sync");
    let names: Vec<_> = peer
        .readdir(ROOT_INO)
        .expect("peer readdir")
        .into_iter()
        .map(|entry| entry.name)
        .collect();
    assert_eq!(
        names
            .iter()
            .filter(|name| name.as_slice() == b"crash-dir")
            .count(),
        1,
        "the republished batch must converge to one entry: {names:?}"
    );
    assert!(peer.lookup(ROOT_INO, b"after-crash").is_ok());
    engine.prepare_for_close().expect("close");
    peer.prepare_for_close().expect("close peer");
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

fn seed_local(db: &Path, format: &FormatInfo) {
    use studiofs_meta::engine::MetaInodes;
    let root_attr = studiofs_meta::types::InodeAttr::new_dir(ROOT_INO, ROOT_INO, 0, 0, 0o755);
    let redb = RedbMetaEngine::open(db).expect("open redb");
    redb.set_format_info(format).expect("set format");
    redb.set_attr(&root_attr).expect("seed root");
}

fn deferred_open_options() -> MetaOpenOptions {
    MetaOpenOptions {
        defer_remote_startup_probes: true,
        ..eager_open_options(false)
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

/// `init` on Redis reserves no client slot, so the first mount must do it.
#[test]
#[ignore = "requires live Valkey via STUDIOFS_TEST_REDIS_URL"]
fn redis_first_deferred_mount_becomes_live_and_allocates() {
    let volume = LiveVolume::new("first");
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("meta.redb");
    seed_local(&db, &volume.format);
    let options = MetaOpenOptions {
        background_poll: true,
        ..deferred_open_options()
    };
    let engine =
        studiofs_meta::open_meta_engine_for_mount(&db, options, Default::default()).unwrap();

    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while engine.pg_sync_status().lifecycle != PgSyncLifecycle::Live {
        assert!(
            std::time::Instant::now() < deadline,
            "first mount stuck: {:?}",
            engine.pg_sync_status()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    engine.next_inode().expect("writable allocator");
    engine.prepare_for_close().unwrap();
}

#[test]
fn redis_cold_mount_refuses_unreachable_controller_even_with_local_root() {
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("meta.redb");
    let format = redis_format("redis-offline", "redis://127.0.0.1:1", "sfs-offline", 1);
    seed_local(&db, &format);
    let error =
        studiofs_meta::open_meta_engine_for_mount(&db, deferred_open_options(), Default::default())
            .err()
            .expect("cold mount needs positive access");
    assert!(error.is_reachability_error(), "{error}");
}

#[test]
#[ignore = "requires live Valkey via STUDIOFS_TEST_REDIS_URL"]
fn redis_mount_admission_and_discovery_refuse_invalid_shared_state() {
    use studiofs_meta::redis_engine::metadata_admin::RedisMetadataAdminBackend;
    use studiofs_meta::shared_metadata::admin::SharedMetadataAdminBackend;
    let live = LiveVolume::new("adm");
    let dir = TempDir::new().unwrap();
    let db = dir.path().join("meta.redb");
    seed_local(&db, &live.format);
    let mount = || {
        studiofs_meta::open_meta_engine_for_mount(&db, deferred_open_options(), Default::default())
    };
    let engine = mount().expect("epoch-zero baseline is readable");
    engine.get_attr(ROOT_INO).unwrap();
    engine.prepare_for_close().unwrap();
    drop(engine);

    let mut admin = live
        .rt
        .block_on(RedisMetadataAdminBackend::connect(
            &test_redis_url(),
            &live.key_prefix,
        ))
        .unwrap();
    for (key, fields, reason) in [
        (
            &live.keys.meta,
            vec!["metadata_format_version", "6"],
            "volume_format_needs_migration",
        ),
        (
            &live.keys.meta,
            vec!["metadata_format_version", "7", "publication_epoch", "1"],
            "volume_policy_missing",
        ),
        (
            &live.globals.layout,
            vec!["unknown_component", "1"],
            "layout",
        ),
    ] {
        let mut change = redis::cmd("HSET");
        change.arg(key).arg(fields);
        live.rt
            .block_on(live.pool.query::<i64>(&change, &CancellationToken::new()))
            .unwrap();
        let observed = live
            .rt
            .block_on(admin.read_volume_head(1))
            .unwrap()
            .unwrap();
        assert_eq!(observed.uuid, live.format.uuid);
        assert_eq!(
            observed.format,
            Some(if reason == "volume_format_needs_migration" {
                6
            } else {
                7
            })
        );
        let error = mount().err().expect("mount must refuse");
        assert!(error.to_string().contains(reason), "{error}");
        let error = live
            .rt
            .block_on(admin.read_discovery_checkpoint(&live.format.name))
            .expect_err("discovery must refuse before pinning");
        assert!(error.to_string().contains(reason), "{error}");
    }
}

/// After a deferred open, the first remote read/publish re-checks the Redis
/// layout and library and refuses a mismatch; once the layout matches again,
/// the next attempt revalidates and proceeds.
#[test]
#[ignore = "requires live Redis OSS >= 8.0.3 or Valkey >= 8.1.3 via STUDIOFS_TEST_REDIS_URL"]
fn redis_deferred_open_revalidates_layout_before_remote_use() {
    let live = LiveVolume::new("l");
    let dir = TempDir::new().expect("tempdir");
    let db = dir.path().join("meta.redb");
    seed_local(&db, &live.format);
    let engine =
        open_meta_engine_with_options(&db, deferred_open_options()).expect("deferred open");

    // An unknown component makes this prefix's layout registry incompatible.
    let mut tamper = redis::cmd("HSET");
    tamper
        .arg(&live.globals.layout)
        .arg("foreign-component")
        .arg("1");
    live.rt
        .block_on(live.pool.query::<i64>(&tamper, &CancellationToken::new()))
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
    restore.arg(&live.globals.layout).arg("foreign-component");
    live.rt
        .block_on(live.pool.query::<i64>(&restore, &CancellationToken::new()))
        .expect("restore layout");
    engine
        .sync_metadata()
        .expect("sync revalidates and proceeds once the layout matches");

    engine.prepare_for_close().expect("close engine");
}

/// Mounted cleanup after a deferred start runs the same layout check as sync:
/// with a mismatched layout neither the janitor lease nor a deletion claim
/// touches the remote GC records.
#[test]
#[ignore = "requires live Redis OSS >= 8.0.3 or Valkey >= 8.1.3 via STUDIOFS_TEST_REDIS_URL"]
fn redis_deferred_janitor_refuses_a_mismatched_layout() {
    const OBJECT: u64 = (4000 << 39) | 21;
    let live = LiveVolume::new("g");
    let dir = TempDir::new().expect("tempdir");
    let db = dir.path().join("meta.redb");
    seed_local(&db, &live.format);
    let engine =
        open_meta_engine_with_options(&db, deferred_open_options()).expect("deferred open");

    let mut tamper = redis::cmd("HSET");
    tamper
        .arg(&live.globals.layout)
        .arg("foreign-component")
        .arg("1");
    live.rt
        .block_on(live.pool.query::<i64>(&tamper, &CancellationToken::new()))
        .expect("tamper layout");

    let error = engine
        .try_acquire_global_janitor_lock()
        .expect_err("the janitor lease must wait for a matching layout");
    assert!(error.to_string().contains("layout"), "unexpected: {error}");
    engine
        .claim_uploaded_object_deletion(OBJECT, "background-gc-1")
        .expect_err("a deletion claim must wait for a matching layout");
    let mut lock = redis::cmd("EXISTS");
    lock.arg(&live.keys.gc_lock);
    let lock_exists: i64 = live
        .rt
        .block_on(live.pool.query(&lock, &CancellationToken::new()))
        .expect("read gc:lock");
    assert_eq!(lock_exists, 0, "no janitor lease is written");
    assert_eq!(
        live.upload_state(OBJECT),
        None,
        "no deletion claim is written"
    );
    assert!(!live.is_gc_candidate(OBJECT));

    engine.prepare_for_close().expect("close engine");
}

/// A mounted deletion claim is fenced by the janitor lease in Lua: once another
/// owner holds `gc:lock` the claim fails as lease lost with no write, and a
/// claim without a held lease never succeeds.
#[test]
#[ignore = "requires live Redis OSS >= 8.0.3 or Valkey >= 8.1.3 via STUDIOFS_TEST_REDIS_URL"]
fn redis_mounted_deletion_claim_requires_the_live_janitor_lease() {
    use studiofs_meta::shared_metadata::SharedJanitorLockPort;

    const OBJECT: u64 = (4000 << 39) | 31;
    let live = LiveVolume::new("k");
    let dir = TempDir::new().expect("tempdir");
    let db = dir.path().join("meta.redb");
    seed_local(&db, &live.format);
    let engine = open_meta_engine_with_options(&db, eager_open_options(false)).expect("open");
    engine.flush_metadata().expect("reserve slot and settle");

    let error = engine
        .claim_uploaded_object_deletion(OBJECT, "background-gc-1")
        .expect_err("no claim without a held janitor lease");
    assert!(error.is_janitor_lease_lost(), "unexpected: {error}");

    assert!(
        engine
            .try_acquire_global_janitor_lock()
            .expect("acquire janitor lock")
    );
    // Another janitor takes over gc:lock behind this mount's back.
    let redis = live.format.metadata.redis.as_ref().expect("redis config");
    let adapter = live
        .rt
        .block_on(studiofs_meta::redis_engine::binding::connect_redis_adapter(
            &redis.url,
            &redis.key_prefix,
        ))
        .expect("connect adapter");
    let mut steal = redis::cmd("DEL");
    steal.arg(&live.keys.gc_lock);
    live.rt
        .block_on(live.pool.query::<i64>(&steal, &CancellationToken::new()))
        .expect("drop gc:lock");
    live.rt
        .block_on(adapter.try_acquire_janitor_lock(
            redis.volume_id,
            "foreign-janitor",
            Duration::from_secs(60),
            &live.ctx,
        ))
        .expect("foreign acquire")
        .expect("foreign janitor holds gc:lock");

    let error = engine
        .claim_uploaded_object_deletion(OBJECT, "background-gc-1")
        .expect_err("Lua refuses a claim under a foreign janitor lease");
    assert!(error.is_janitor_lease_lost(), "unexpected: {error}");
    assert_eq!(
        live.upload_state(OBJECT),
        None,
        "no deletion claim is written"
    );
    assert!(!live.is_gc_candidate(OBJECT));

    engine
        .release_global_janitor_lock()
        .expect("releasing a lost lease is a no-op");
    let error = engine
        .claim_uploaded_object_deletion(OBJECT, "background-gc-1")
        .expect_err("no claim after the lease is released");
    assert!(error.is_janitor_lease_lost(), "unexpected: {error}");
    engine.prepare_for_close().expect("close");
}

/// Dropping a live volume, as a failing test does while unwinding, unlinks the
/// dynamic volume keys and the prefix's `{global}` keys.
#[test]
#[ignore = "requires live Redis OSS >= 8.0.3 or Valkey >= 8.1.3 via STUDIOFS_TEST_REDIS_URL"]
fn redis_live_volume_drop_unlinks_every_prefix_key() {
    let live = LiveVolume::new("c");
    let dir = TempDir::new().expect("tempdir");
    let db = dir.path().join("meta.redb");
    seed_local(&db, &live.format);
    let engine = open_meta_engine_with_options(&db, eager_open_options(false)).expect("open");
    engine
        .create_dir(ROOT_INO, b"cleanup-dir", 1000, 1000, 0o755)
        .expect("create dir");
    engine.flush_metadata().expect("publish");
    engine.prepare_for_close().expect("close");
    drop(engine);
    let keys = live.prefix_keys().expect("scan test keys");
    assert!(
        keys.iter().any(|key| key.contains(":{global}:")),
        "expected global keys: {keys:?}"
    );
    assert!(
        keys.iter().any(|key| key.contains(":{v:1}:")),
        "expected volume keys: {keys:?}"
    );

    let key_prefix = live.key_prefix.clone();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build runtime");
    let pool = rt
        .block_on(RedisPool::connect(
            RedisEndpoint::parse(&test_redis_url()).expect("parse redis url"),
            RedisPoolConfig::default(),
            &CancellationToken::new(),
        ))
        .expect("connect redis pool");
    drop(live);
    let left = scan_prefix_keys(&rt, &pool, &key_prefix).expect("scan test keys");
    assert!(left.is_empty(), "keys left after drop: {left:?}");
}

/// The mounted Janitor retires this client's abandoned uploads on Redis under
/// its janitor lease, as the PostgreSQL mount does: an acknowledged local
/// deletion marker turns an `uploaded` object `delete_pending` and enqueues it,
/// while an `uploading` object, whose PUT may still be in flight, stays put.
#[test]
#[ignore = "requires live Redis OSS >= 8.0.3 or Valkey >= 8.1.3 via STUDIOFS_TEST_REDIS_URL"]
fn redis_mounted_janitor_retires_abandoned_uploads_under_its_lease() {
    use studiofs_meta::snapshot_ports::{UploadedFragmentLedger, UploadedFragmentLedgerEntry};

    const PAYLOAD_COUNTER_BITS: u32 = 39;
    const UPLOADED: u64 = (4000 << PAYLOAD_COUNTER_BITS) | 11;
    const UPLOADING: u64 = (4000 << PAYLOAD_COUNTER_BITS) | 12;

    let live = LiveVolume::new("r");
    let dir = TempDir::new().expect("tempdir");
    let db = dir.path().join("meta.redb");
    seed_local(&db, &live.format);
    let engine = open_meta_engine_with_options(&db, eager_open_options(false)).expect("open");
    engine.flush_metadata().expect("reserve slot and settle");

    let redis = live.format.metadata.redis.as_ref().expect("redis config");
    let adapter = live
        .rt
        .block_on(studiofs_meta::redis_engine::binding::connect_redis_adapter(
            &redis.url,
            &redis.key_prefix,
        ))
        .expect("connect adapter");
    let ledger = adapter.upload_ledger(redis.volume_id);
    let entry = |object_id: u64| UploadedFragmentLedgerEntry {
        volume_id: redis.volume_id,
        object_id,
        fragment_index: 0,
        object_key: format!("objects/{object_id}/0"),
        expected_byte_length: 1,
        expected_sha256: [7; 32],
    };
    ledger
        .begin_fragment_uploads(&[entry(UPLOADED), entry(UPLOADING)])
        .expect("begin uploads");
    ledger
        .confirm_fragment_uploads(&[entry(UPLOADED)])
        .expect("confirm upload");
    engine
        .add_pending_deletions(&[(UPLOADED, 1), (UPLOADING, 1)])
        .expect("record local deletions");

    // Without the janitor lease the fenced script cannot run; markers wait.
    engine
        .flush_metadata()
        .expect("flush without janitor lease");
    assert_eq!(live.upload_state(UPLOADED).as_deref(), Some("uploaded"));

    assert!(
        engine
            .try_acquire_global_janitor_lock()
            .expect("acquire janitor lock")
    );
    assert_eq!(
        live.upload_state(UPLOADED).as_deref(),
        Some("delete_pending")
    );
    assert!(live.is_gc_candidate(UPLOADED));
    assert_eq!(live.upload_state(UPLOADING).as_deref(), Some("uploading"));
    assert!(!live.is_gc_candidate(UPLOADING));

    engine
        .release_global_janitor_lock()
        .expect("release janitor lock");
    engine.prepare_for_close().expect("close");
}

#[test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL"]
fn rolling_expansion_valkey_lost_lease_and_lost_reply_preserve_registry() {
    use studiofs_meta::redis_engine::lua_library::{
        LuaCommitLayoutRequest, LuaLayoutComponentEntry, commit_layout_cmd,
        decode_commit_layout_reply,
    };
    use studiofs_meta::shared_metadata::SharedMetadataError;
    let live = LiveVolume::new("rolling");
    let global = &live.globals;
    let marker = format!("{}:rolling-probe", global.layout);
    let run = |cmd: &redis::Cmd| -> redis::Value {
        live.rt
            .block_on(live.pool.query(cmd, &CancellationToken::new()))
            .unwrap()
    };
    let registry = || run(redis::cmd("HGETALL").arg(&global.layout));
    let before = registry();
    let read = || run(redis::cmd("HGET").arg(&marker).arg("probe"));
    let acquire = |owner: &str| {
        assert_eq!(
            run(redis::cmd("SET")
                .arg(&global.layout_lock)
                .arg(owner)
                .arg("NX")
                .arg("PX")
                .arg(10000)),
            redis::Value::Okay
        );
        read()
    };
    let commit = |owner: &str| {
        run(&commit_layout_cmd(
            [&marker, &global.layout_lock],
            &LuaCommitLayoutRequest {
                lock_token: owner.into(),
                components: vec![LuaLayoutComponentEntry {
                    name: "probe".into(),
                    version: 1,
                    checksum: "0123456789abcdef".into(),
                }],
            },
        ))
    };
    assert_eq!(acquire("first"), redis::Value::Nil);
    // Transfer ownership deterministically instead of waiting for the TTL.
    run(redis::cmd("SET")
        .arg(&global.layout_lock)
        .arg("second")
        .arg("XX")
        .arg("PX")
        .arg(10000));
    assert!(matches!(
        decode_commit_layout_reply(commit("first")),
        Err(SharedMetadataError::LeaseLost { .. })
    ));
    assert_eq!(read(), redis::Value::Nil);
    drop(commit("second")); // committed, but the caller lost its reply
    let saved = read();
    assert!(
        matches!(&saved,redis::Value::BulkString(bytes) if bytes.starts_with(b"1:0123456789abcdef:"))
    );
    // A retry re-reads the marker while owning the lease and skips the FCALL.
    assert_eq!(acquire("retry"), saved);
    assert_eq!(registry(), before);
    live.rt
        .block_on(
            studiofs_meta::redis_engine::bootstrap::validate_layout_and_library(
                &live.pool, global, &live.ctx,
            ),
        )
        .unwrap();
}

#[test]
#[ignore = "isolated Valkey"]
fn backup_source_valkey_replays_without_writer() {
    use studiofs_meta::pg_engine::backup_source::BackupSource;
    let live = LiveVolume::new("backup");
    let dir = TempDir::new_in(std::env::current_exe().unwrap().parent().unwrap()).unwrap();
    let db = dir.path().join("writer");
    seed_local(&db, &live.format);
    let writer = open_meta_engine_with_options(&db, eager_open_options(false)).unwrap();
    writer
        .create_dir(ROOT_INO, b"published", 0, 0, 0o755)
        .unwrap();
    writer.flush_metadata().unwrap();
    let before = live.head_version();
    let private = TempDir::new_in(dir.path()).unwrap();
    let mut reader = live
        .rt
        .block_on(BackupSource::from_binding(
            live.format.clone(),
            private.path(),
            "*",
        ))
        .unwrap();
    assert_eq!(live.rt.block_on(reader.reconcile()).unwrap(), before);
    assert_eq!(live.head_version(), before);
    writer.create_dir(ROOT_INO, b"next", 0, 0, 0o755).unwrap();
    writer.flush_metadata().unwrap();
    let cut = live.rt.block_on(reader.reconcile()).unwrap();
    assert!(cut > before);
    let page = reader.children(cut, &[], b"", 10).unwrap();
    assert_eq!(page.entries.len(), 2);
    assert_eq!(page.entries[0].chain[0].0, b"next");
    assert_eq!(page.entries[1].chain[0].0, b"published");
    assert!(page.resume.is_none());
}
