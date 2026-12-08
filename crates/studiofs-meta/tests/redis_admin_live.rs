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
use studiofs_meta::redis_engine::keyspace::{GlobalKeys, RedisKeyPrefix, VolumeKeys};
use studiofs_meta::redis_engine::lua_library::{
    LuaStageVolumeInit, decode_stage_volume_init_reply, reserve_volume_identity_cmd,
    stage_volume_init_cmd,
};
use studiofs_meta::redis_engine::metadata_admin::RedisMetadataAdminBackend;
use studiofs_meta::shared_metadata::admin::{
    DestroyTarget, SharedMetadataAdminBackend, VolumeDestroyStart, check_init_name,
};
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
    // Head 0 with a published checkpoint is a finished seed: the atomic fence
    // must refuse it however old the stage is.
    backdate(
        url,
        &VolumeKeys::new(&RedisKeyPrefix::new(prefix)?, volume_id)?.settings,
        "updated_at_ms",
    )
    .await?;
    check(
        !admin.reclaim_abandoned_init(&name).await?,
        "reclaim removed a volume whose head-0 checkpoint is published",
    )?;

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
    // Full destroy (SFS-1169): a stale local UUID refuses before the fence; the
    // fence repeats, so a retried destroy resumes on the fenced volume.
    check(
        matches!(
            admin
                .read_volume_destroy_target(volume_id, "stale-local-uuid")
                .await,
            Err(studiofs_meta::engine::MetaError::UuidMismatch { .. })
        ),
        "destroy read accepted a stale local UUID",
    )?;
    let target = admin
        .read_volume_destroy_target(volume_id, &volume_uuid)
        .await?
        .ok_or("destroy target missing")?;
    // A binding changed after it was shown (`umeta`) refuses with nothing written.
    let mut moved = target.format().clone();
    moved.bucket = "moved-bucket".to_owned();
    let moved = DestroyTarget::new(moved.clone(), serde_json::to_vec(&moved)?);
    check(
        admin
            .begin_volume_destroy(volume_id, &moved)
            .await
            .is_err_and(|error| error.to_string().contains("S3 binding changed")),
        "destroy fence accepted a changed storage binding",
    )?;
    check(
        matches!(
            admin.begin_volume_destroy(volume_id, &target).await?,
            VolumeDestroyStart::OwnsPayload
        ),
        "fenced volume does not own its payload prefix",
    )?;
    check(
        matches!(
            admin.begin_volume_destroy(volume_id, &target).await?,
            VolumeDestroyStart::OwnsPayload
        ),
        "repeated destroy fence did not resume the fenced volume",
    )?;
    // A second destroy refuses while the claim is live, then takes over once it
    // expired; the superseded destroy can neither renew nor finish.
    let mut rival = RedisMetadataAdminBackend::connect(url, prefix)
        .await
        .map_err(|_| "cannot connect the rival admin backend")?;
    check(
        rival
            .begin_volume_destroy(volume_id, &target)
            .await
            .is_err_and(|error| error.to_string().contains("another destroy")),
        "a second destroy ran while the first claim was live",
    )?;
    let globals = GlobalKeys::new(&RedisKeyPrefix::new(prefix)?);
    backdate(
        url,
        &globals.vol_init_owner,
        &format!("destroy_exp:{volume_id}"),
    )
    .await?;
    check(
        matches!(
            rival.begin_volume_destroy(volume_id, &target).await?,
            VolumeDestroyStart::OwnsPayload
        ),
        "an expired claim was not taken over",
    )?;
    check(
        admin.renew_destroy_claim(volume_id).await.is_err(),
        "a superseded destroy renewed its claim",
    )?;
    check(
        admin.delete_volume(volume_id).await.is_err(),
        "a superseded destroy deleted the volume",
    )?;
    check(
        admin.volume_name_exists(&name).await?,
        "a superseded destroy released the name",
    )?;
    check(
        rival.delete_volume(volume_id).await? == 1,
        "delete did not remove the volume identity",
    )?;
    Box::new(rival).close().await?;
    check(
        admin
            .read_volume_destroy_target(volume_id, &volume_uuid)
            .await?
            .is_none(),
        "destroy read did not report a deleted volume as gone",
    )?;
    check(
        matches!(
            admin.begin_volume_destroy(volume_id, &target).await?,
            VolumeDestroyStart::RemoteGone
        ),
        "destroy fence did not report a deleted volume as gone",
    )?;
    check(
        !admin.volume_name_exists(&name).await?,
        "destroyed volume name is still registered",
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
    // A young stage may belong to an init that is still running.
    let young = retry.reclaim_abandoned_init(&name).await;
    check(
        young.is_err_and(|error| error.to_string().contains("started recently")),
        "reclaim did not protect a recent initialization",
    )?;
    let volume_pattern = keys.meta.replace(":meta", ":*");
    check(
        count_keys(url, &volume_pattern).await? > 0,
        "the volume key pattern matches nothing before reclaim",
    )?;
    backdate(url, &keys.settings, "updated_at_ms").await?;
    // The same call `studiofs init` makes before its name check.
    let name_check = check_init_name(&mut retry, &name).await?;
    check(
        name_check.reclaimed && !name_check.exists,
        "the init name check did not free the unfinished registration",
    )?;
    // Nothing of the volume survives: static keys, crypto:keys, and blobs.
    check(
        count_keys(url, &volume_pattern).await? == 0,
        "reclaim left keys of the volume behind",
    )?;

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

/// Kilo r4838372884: a reclaim of an unseeded init that a full destroy already
/// claimed and fenced must write nothing and keep the name registered.
async fn run_reclaim_after_destroy_fence_flow(url: &str, prefix: &str) -> TestResult {
    let mut admin = RedisMetadataAdminBackend::connect(url, prefix)
        .await
        .map_err(|_| "cannot connect the admin backend to the test Redis server")?;
    admin.provision_schema().await?;
    let name = format!("fenced-{}", Uuid::new_v4().simple());
    let volume_uuid = Uuid::new_v4().to_string();
    let encryption = EncryptionConfig::new([0x4e; ENCRYPTION_KEY_LENGTH]);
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
        encryption,
    ))?;
    let keys = VolumeKeys::new(&RedisKeyPrefix::new(prefix)?, volume_id)?;
    let client = redis::Client::open(url).map_err(|_| "invalid test Redis URL")?;
    let mut conn = client
        .get_multiplexed_async_connection()
        .await
        .map_err(|_| "cannot connect to the test Redis server")?;
    // A foreign checkpoint lease leaves the volume active at head 0, unpublished.
    redis::cmd("HSET")
        .arg(&keys.chk_lease)
        .arg("owner")
        .arg("crash-blocker")
        .arg("fencing_token")
        .arg(1)
        .arg("expires_at_ms")
        .arg(i64::MAX / 2)
        .query_async::<()>(&mut conn)
        .await?;
    let seeded = admin
        .seed_initial_metadata_state(volume_id, b"unpublished", &format_bytes)
        .await;
    check(seeded.is_err(), "seed published despite the foreign lease")?;
    redis::cmd("UNLINK")
        .arg(&keys.chk_lease)
        .query_async::<()>(&mut conn)
        .await?;
    backdate(url, &keys.settings, "updated_at_ms").await?;

    let target = admin
        .read_volume_destroy_target(volume_id, &volume_uuid)
        .await?
        .ok_or("destroy target missing")?;
    check(
        matches!(
            admin.begin_volume_destroy(volume_id, &target).await?,
            VolumeDestroyStart::OwnsPayload
        ),
        "destroy did not claim and fence the unseeded volume",
    )?;
    let volume_pattern = keys.meta.replace(":meta", ":*");
    let before = count_keys(url, &volume_pattern).await?;
    let mut reclaimer = RedisMetadataAdminBackend::connect(url, prefix)
        .await
        .map_err(|_| "cannot connect the reclaiming admin backend")?;
    check(
        !reclaimer.reclaim_abandoned_init(&name).await?,
        "reclaim took over a destroy-fenced volume",
    )?;
    check(
        reclaimer.volume_name_exists(&name).await?,
        "reclaim released the name during a destroy",
    )?;
    check(
        count_keys(url, &volume_pattern).await? == before,
        "reclaim deleted keys of a destroy-fenced volume",
    )?;
    Box::new(reclaimer).close().await?;
    check(
        admin.delete_volume(volume_id).await? == 1,
        "the destroy did not finish",
    )?;
    Box::new(admin).close().await?;
    Ok(())
}

/// Counts the keys matching a SCAN `pattern`.
async fn count_keys(url: &str, pattern: &str) -> TestResult<usize> {
    let client = redis::Client::open(url).map_err(|_| "invalid test Redis URL")?;
    let mut conn = client
        .get_multiplexed_async_connection()
        .await
        .map_err(|_| "cannot connect to the test Redis server")?;
    let mut cursor: u64 = 0;
    let mut found = 0;
    loop {
        let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
            .arg(cursor)
            .arg("MATCH")
            .arg(pattern)
            .arg("COUNT")
            .arg(500)
            .query_async(&mut conn)
            .await?;
        found += keys.len();
        if next == 0 {
            return Ok(found);
        }
        cursor = next;
    }
}

/// Moves a server-time field ten minutes back, past the reclaim grace period.
async fn backdate(url: &str, key: &str, field: &str) -> TestResult {
    let client = redis::Client::open(url).map_err(|_| "invalid test Redis URL")?;
    let mut conn = client
        .get_multiplexed_async_connection()
        .await
        .map_err(|_| "cannot connect to the test Redis server")?;
    let at: u64 = redis::cmd("HGET")
        .arg(key)
        .arg(field)
        .query_async(&mut conn)
        .await?;
    redis::cmd("HSET")
        .arg(key)
        .arg(field)
        .arg(at.saturating_sub(600_000))
        .query_async::<()>(&mut conn)
        .await?;
    Ok(())
}

/// An init that stopped right after reserving its identity, before staging
/// `format_info`: the name must still be reclaimable once the reservation is old.
async fn run_reserved_only_flow(url: &str, prefix: &str) -> TestResult {
    let mut admin = RedisMetadataAdminBackend::connect(url, prefix)
        .await
        .map_err(|_| "cannot connect the admin backend to the test Redis server")?;
    admin.provision_schema().await?;
    let name = format!("reserved-{}", Uuid::new_v4().simple());
    let encryption = EncryptionConfig::new([0x4e; ENCRYPTION_KEY_LENGTH]);
    let identity = validate_volume_crypto_provisioning(DEFAULT_BLOCK_SIZE, &encryption)?;
    let volume_id = admin
        .create_volume(
            &name,
            &Uuid::new_v4().to_string(),
            encryption.enabled,
            &identity,
        )
        .await?;

    let globals = GlobalKeys::new(&RedisKeyPrefix::new(prefix)?);
    let client = redis::Client::open(url).map_err(|_| "invalid test Redis URL")?;
    let mut conn = client
        .get_multiplexed_async_connection()
        .await
        .map_err(|_| "cannot connect to the test Redis server")?;
    reserve_volume_identity_cmd(
        globals.volume_identity_keys(),
        volume_id,
        &name,
        &Uuid::new_v4().to_string(),
        "crashed-attempt",
    )
    .query_async::<redis::Value>(&mut conn)
    .await?;
    check(
        admin.volume_name_exists(&name).await?,
        "the reservation did not register the name",
    )?;
    let young = admin.reclaim_abandoned_init(&name).await;
    check(
        young.is_err_and(|error| error.to_string().contains("started recently")),
        "reclaim did not protect a recent reservation",
    )?;
    let at_field = format!("at:{volume_id}");
    backdate(url, &globals.vol_init_owner, &at_field).await?;
    check(
        admin.reclaim_abandoned_init(&name).await?,
        "reclaim did not release the stale reservation",
    )?;
    check(
        !admin.volume_name_exists(&name).await?,
        "the name is still registered after reclaim",
    )?;
    let leftover: i64 = redis::cmd("HEXISTS")
        .arg(&globals.vol_init_owner)
        .arg(&at_field)
        .query_async(&mut conn)
        .await?;
    check(leftover == 0, "release left the reservation time behind")?;

    // The stalled attempt wakes up and stages under its old token: refused,
    // so no volume can appear under the released ID.
    let keys = VolumeKeys::new(&RedisKeyPrefix::new(prefix)?, volume_id)?;
    let late = stage_volume_init_cmd(
        keys.volume_init_keys(),
        &LuaStageVolumeInit {
            init_token: "crashed-attempt".to_owned(),
            format_json: br#"{"name":"late"}"#.to_vec(),
            settings_revision: 0,
            settings_json: b"{}".to_vec(),
        },
    )
    .query_async::<redis::Value>(&mut conn)
    .await?;
    // The fence itself must refuse it (VOLUME_INIT_ABORTED), not any other
    // error; the decoder's rendered message is redacted, so read the raw reply.
    let refusal = match &late {
        redis::Value::Array(items) => items
            .iter()
            .map(|item| match item {
                redis::Value::BulkString(bytes) => String::from_utf8_lossy(bytes).into_owned(),
                _ => String::new(),
            })
            .collect::<Vec<_>>(),
        _ => Vec::new(),
    };
    check(
        refusal.first().map(String::as_str) == Some("err")
            && refusal.get(1).map(String::as_str) == Some("VOLUME_INIT_ABORTED"),
        &format!("the late stage was not refused by the token fence: {refusal:?}"),
    )?;
    check(
        decode_stage_volume_init_reply(late).is_err(),
        "the library accepted the late stage",
    )?;
    let staged: i64 = redis::cmd("EXISTS")
        .arg(&keys.format_info)
        .query_async(&mut conn)
        .await?;
    let payload: i64 = redis::cmd("HEXISTS")
        .arg(&keys.settings)
        .arg("payload")
        .query_async(&mut conn)
        .await?;
    check(
        staged == 0 && payload == 0,
        "a late stage of the reclaimed attempt landed",
    )?;
    Box::new(admin).close().await?;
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

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL pointing at a Redis-compatible server"]
async fn redis_init_stopped_after_reservation_is_reclaimed() {
    let Ok(url) = std::env::var(URL_ENV) else {
        eprintln!("skipped: {URL_ENV} is not set; no Redis server was contacted");
        return;
    };
    let prefix = format!("sfs:test:{}", Uuid::new_v4());

    let flow = run_reserved_only_flow(&url, &prefix).await;
    let cleanup = delete_prefix_keys(&url, &prefix).await;

    flow.expect("reserved-only reclaim");
    cleanup.expect("delete test keys");
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL pointing at a Redis-compatible server"]
async fn redis_reclaim_never_adopts_a_destroy_fence() {
    let Ok(url) = std::env::var(URL_ENV) else {
        eprintln!("skipped: {URL_ENV} is not set; no Redis server was contacted");
        return;
    };
    let prefix = format!("sfs:test:{}", Uuid::new_v4());

    let flow = run_reclaim_after_destroy_fence_flow(&url, &prefix).await;
    let cleanup = delete_prefix_keys(&url, &prefix).await;

    flow.expect("reclaim after destroy fence");
    cleanup.expect("delete test keys");
}
