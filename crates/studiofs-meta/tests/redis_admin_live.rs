//! Live admin round trip for a Redis-backed `studiofs init` volume (SFS-1048).
//!
//! Provisions the schema, creates a volume, seeds its head-0 state, applies the
//! initial settings, reads the head and the discovery checkpoint back by name,
//! and deletes the volume.
//!
//! **Isolation rule:** the test runs only against `STUDIOFS_TEST_REDIS_URL` and
//! writes only under a fresh random `sfs:test:<uuid>` prefix, which it deletes
//! at the end. It never touches the default `sfs:v1` namespace or any other
//! deployment's keys on a shared server.
//!
//! Run with:
//! `cargo test -p studiofs-meta --features redis --test redis_admin_live -- --ignored --nocapture`

#![cfg(feature = "redis")]
#![forbid(unsafe_code)]

use studiofs_meta::engine::MetaFormat;
use studiofs_meta::redb_engine::RedbMetaEngine;
use studiofs_meta::redis_engine::keyspace::{RedisKeyPrefix, VolumeKeys};
use studiofs_meta::redis_engine::metadata_admin::RedisMetadataAdminBackend;
use studiofs_meta::shared_metadata::admin::SharedMetadataAdminBackend;
use studiofs_meta::shared_metadata::lifecycle::crypto::validate_volume_crypto_provisioning;
use studiofs_meta::trash::CompressionPolicy;
use studiofs_meta::{
    CURRENT_FORMAT_VERSION, DEFAULT_BLOCK_SIZE, ENCRYPTION_KEY_LENGTH, EncryptionConfig, FormatInfo,
};
use uuid::Uuid;

const URL_ENV: &str = "STUDIOFS_TEST_REDIS_URL";

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn check(condition: bool, message: &str) -> TestResult {
    if condition {
        Ok(())
    } else {
        Err(message.into())
    }
}

/// Provisions and exercises one volume under `prefix`. Errors never echo the URL.
async fn run_admin_flow(url: &str, prefix: &str) -> TestResult {
    let mut admin = RedisMetadataAdminBackend::connect(url, prefix)
        .await
        .map_err(|_| "cannot connect the admin backend to the test Redis server")?;
    admin.provision_schema().await?;

    let name = format!("live-{}", Uuid::new_v4().simple());
    let volume_uuid = Uuid::new_v4().to_string();
    let encryption = EncryptionConfig::new([0x5a; ENCRYPTION_KEY_LENGTH]);
    let identity = validate_volume_crypto_provisioning(DEFAULT_BLOCK_SIZE, &encryption)?;
    let volume_id = admin
        .create_volume(&name, &volume_uuid, encryption.enabled, &identity)
        .await?;

    let format = live_format(url, prefix, volume_id, &name, &volume_uuid, encryption);
    let format_bytes = serde_json::to_vec(&format)?;
    // A real serving checkpoint, built the way `studiofs init` builds it.
    let local_dir = studiofs_test_support::workspace_target_tempdir("redis-admin-live-");
    let local = RedbMetaEngine::open(local_dir.path().join("volume.db"))?;
    local.set_format_info(&format)?;
    local.init_root(0, 0)?;
    let checkpoint = local.export_serving_checkpoint_bytes()?;
    drop(local);
    admin
        .seed_initial_metadata_state(volume_id, &checkpoint, &format_bytes)
        .await?;

    let now_ms = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let settings = admin
        .set_initial_volume_settings(
            volume_id,
            CompressionPolicy::zstd_default(),
            0,
            "live-test-client",
            now_ms,
        )
        .await?
        .ok_or("initial settings hit a revision conflict")?;
    check(
        settings.compression == CompressionPolicy::zstd_default(),
        "initial compression policy was not stored",
    )?;

    let head = admin
        .read_volume_head(volume_id)
        .await?
        .ok_or("volume head is missing after seed")?;
    let descriptor = admin
        .read_discovery_checkpoint(&name)
        .await
        .map_err(|error| format!("discovery failed: {error}"))?;
    // The initial settings are their own event, so they advance the head past
    // the head-0 checkpoint; discovery replays that tail.
    check(
        head.head_version == 1,
        "head is not at version 1 after settings",
    )?;
    check(
        descriptor.volume_id == volume_id,
        "discovery resolved another volume ID",
    )?;
    check(
        descriptor.remote_head_version == head.head_version && descriptor.checkpoint_version == 0,
        "discovered checkpoint does not match the volume head",
    )?;
    check(
        descriptor.volume_uuid == volume_uuid,
        "discovered UUID does not match the created volume",
    )?;
    check(
        descriptor.checkpoint_bytes == checkpoint,
        "discovered checkpoint bytes differ from the seeded bytes",
    )?;

    check(
        !admin.reclaim_abandoned_init(&name).await?,
        "reclaim touched a fully seeded volume",
    )?;
    check(
        admin.delete_volume(volume_id).await? == 1,
        "delete did not remove the volume identity",
    )?;
    Box::new(admin).close().await?;
    Ok(())
}

fn live_format(
    url: &str,
    prefix: &str,
    volume_id: i64,
    name: &str,
    volume_uuid: &str,
    encryption: EncryptionConfig,
) -> FormatInfo {
    let mut metadata = studiofs_meta::schema::shared_metadata_config(url, volume_id);
    if let Some(redis) = metadata.redis.as_mut() {
        redis.key_prefix = prefix.to_owned();
    }
    FormatInfo {
        format_version: CURRENT_FORMAT_VERSION,
        name: name.to_owned(),
        uuid: volume_uuid.to_owned(),
        endpoint: "https://s3.example.invalid".to_owned(),
        bucket: "live-test".to_owned(),
        access_key: "live-test-access".to_owned(),
        secret_key: "live-test-secret".to_owned(),
        region: "us-east-1".to_owned(),
        data_prefix: format!("{name}/objects/"),
        metadata,
        encryption,
        block_size: DEFAULT_BLOCK_SIZE,
    }
}

/// An init that stopped after activation but before its head-0 checkpoint: a
/// foreign checkpoint lease makes the publish fail after the volume is active.
/// A later admin connection must reclaim the name (P1 of the SFS-1048 review).
async fn run_interrupted_init_flow(url: &str, prefix: &str) -> TestResult {
    let mut admin = RedisMetadataAdminBackend::connect(url, prefix)
        .await
        .map_err(|_| "cannot connect the admin backend to the test Redis server")?;
    admin.provision_schema().await?;
    let name = format!("crash-{}", Uuid::new_v4().simple());
    let volume_uuid = Uuid::new_v4().to_string();
    let encryption = EncryptionConfig::new([0x3c; ENCRYPTION_KEY_LENGTH]);
    let identity = validate_volume_crypto_provisioning(DEFAULT_BLOCK_SIZE, &encryption)?;
    let volume_id = admin
        .create_volume(&name, &volume_uuid, encryption.enabled, &identity)
        .await?;
    let format_bytes = serde_json::to_vec(&live_format(
        url,
        prefix,
        volume_id,
        &name,
        &volume_uuid,
        encryption.clone(),
    ))?;

    let keys = VolumeKeys::new(&RedisKeyPrefix::new(prefix)?, volume_id)?;
    let client = redis::Client::open(url).map_err(|_| "invalid test Redis URL")?;
    let mut conn = client
        .get_multiplexed_async_connection()
        .await
        .map_err(|_| "cannot connect to the test Redis server")?;
    let far_future = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis(),
    )? + 600_000;
    redis::cmd("HSET")
        .arg(&keys.chk_lease)
        .arg("owner")
        .arg("crash-blocker")
        .arg("fencing_token")
        .arg(1)
        .arg("expires_at_ms")
        .arg(far_future)
        .query_async::<()>(&mut conn)
        .await?;
    let seeded = admin
        .seed_initial_metadata_state(volume_id, b"unpublished", &format_bytes)
        .await;
    check(seeded.is_err(), "seed published despite the foreign lease")?;
    Box::new(admin).close().await?;
    redis::cmd("UNLINK")
        .arg(&keys.chk_lease)
        .query_async::<()>(&mut conn)
        .await?;

    let mut retry = RedisMetadataAdminBackend::connect(url, prefix)
        .await
        .map_err(|_| "cannot reconnect the admin backend")?;
    check(
        retry.volume_name_exists(&name).await?,
        "the interrupted init did not leave its name registered",
    )?;
    check(
        retry.reclaim_abandoned_init(&name).await?,
        "reclaim did not remove the unfinished registration",
    )?;
    check(
        !retry.volume_name_exists(&name).await?,
        "the name is still registered after reclaim",
    )?;
    let leftover: i64 = redis::cmd("EXISTS")
        .arg(&keys.meta)
        .arg(&keys.format_info)
        .arg(&keys.settings)
        .query_async(&mut conn)
        .await?;
    check(leftover == 0, "reclaim left volume keys behind")?;

    // The freed name is usable again by a fresh init.
    let encryption = EncryptionConfig::new([0x3d; ENCRYPTION_KEY_LENGTH]);
    let identity = validate_volume_crypto_provisioning(DEFAULT_BLOCK_SIZE, &encryption)?;
    let again = retry
        .create_volume(
            &name,
            &Uuid::new_v4().to_string(),
            encryption.enabled,
            &identity,
        )
        .await?;
    check(again != volume_id, "a reclaimed volume ID was reused")?;
    Box::new(retry).close().await?;
    Ok(())
}

/// Deletes every key under `<prefix>:` with SCAN, so no test key outlives the run.
async fn delete_prefix_keys(url: &str, prefix: &str) -> TestResult<usize> {
    let client = redis::Client::open(url).map_err(|_| "invalid test Redis URL")?;
    let mut conn = client
        .get_multiplexed_async_connection()
        .await
        .map_err(|_| "cannot connect to the test Redis server for cleanup")?;
    let pattern = format!("{prefix}:*");
    let mut cursor: u64 = 0;
    let mut removed = 0;
    loop {
        let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
            .arg(cursor)
            .arg("MATCH")
            .arg(&pattern)
            .arg("COUNT")
            .arg(500)
            .query_async(&mut conn)
            .await?;
        if !keys.is_empty() {
            removed += redis::cmd("UNLINK")
                .arg(&keys)
                .query_async::<usize>(&mut conn)
                .await?;
        }
        if next == 0 {
            return Ok(removed);
        }
        cursor = next;
    }
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL pointing at a Redis-compatible server"]
async fn redis_init_volume_round_trips_under_a_private_prefix() {
    let Ok(url) = std::env::var(URL_ENV) else {
        eprintln!("skipped: {URL_ENV} is not set; no Redis server was contacted");
        return;
    };
    let prefix = format!("sfs:test:{}", Uuid::new_v4());

    let flow = run_admin_flow(&url, &prefix).await;
    let cleanup = delete_prefix_keys(&url, &prefix).await;

    flow.expect("Redis admin round trip");
    let removed = cleanup.expect("delete test keys");
    eprintln!("deleted {removed} test key(s) under the run prefix");
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL pointing at a Redis-compatible server"]
async fn redis_interrupted_init_is_reclaimed_by_the_next_init() {
    let Ok(url) = std::env::var(URL_ENV) else {
        eprintln!("skipped: {URL_ENV} is not set; no Redis server was contacted");
        return;
    };
    let prefix = format!("sfs:test:{}", Uuid::new_v4());

    let flow = run_interrupted_init_flow(&url, &prefix).await;
    let cleanup = delete_prefix_keys(&url, &prefix).await;

    flow.expect("interrupted init reclaim");
    cleanup.expect("delete test keys");
}
