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

use std::collections::BTreeSet;
use std::sync::Once;

use studiofs_meta::MetaError;
use studiofs_meta::compat::ClientCapabilities;
use studiofs_meta::engine::MetaFormat;
use studiofs_meta::redb_engine::RedbMetaEngine;
use studiofs_meta::redis_engine::cutover::{
    LuaCutoverRequest, decode_execute_feature_cutover_reply, execute_feature_cutover_cmd,
};
use studiofs_meta::redis_engine::keyspace::{GlobalKeys, RedisKeyPrefix, VolumeKeys};
use studiofs_meta::redis_engine::lua_library::{
    LuaStageVolumeInit, decode_stage_volume_init_reply, decode_validate_reply,
    reserve_volume_identity_cmd, stage_volume_init_cmd, validate_publication_session_cmd,
};
use studiofs_meta::redis_engine::metadata_admin::RedisMetadataAdminBackend;
use studiofs_meta::schema::MetadataBackend;
use studiofs_meta::shared_metadata::admin::{
    DestroyTarget, SharedMetadataAdminBackend, VolumeDestroyStart, check_init_name,
};
use studiofs_meta::shared_metadata::error::{PublicationFenceReason, SharedMetadataError};
use studiofs_meta::shared_metadata::lifecycle::crypto::validate_volume_crypto_provisioning;
use studiofs_meta::shared_metadata::types::PublicationFence;
use studiofs_meta::trash::CompressionPolicy;
use studiofs_meta::volume_protocol::{
    CapabilityRole, CutoverBlocker, CutoverLocalState, CutoverPhase, CutoverRequest, FeatureState,
    OfflineClientPolicy, ProtocolRejection,
};
use studiofs_meta::{
    CURRENT_FORMAT_VERSION, DEFAULT_BLOCK_SIZE, ENCRYPTION_KEY_LENGTH, EncryptionConfig, FormatInfo,
};
use uuid::Uuid;

const URL_ENV: &str = "STUDIOFS_TEST_REDIS_URL";

/// Returns the Redis URL from the process environment, falling back to the
/// workspace `.env` (or `STUDIOFS_TEST_REDIS_ENV_FILE`) like the other Redis live
/// tests. dotenvy never overrides a variable that is already set.
///
/// These tests are `#[ignore]`d, so reaching this means `--ignored` asked for
/// them explicitly: a missing, empty, or unreadable URL fails the test instead
/// of passing without contacting a server. The URL is never printed.
fn redis_url() -> String {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let root = studiofs_test_support::workspace_root();
        if let Some(file) = std::env::var_os("STUDIOFS_TEST_REDIS_ENV_FILE") {
            let path = root.join(file);
            assert!(
                path.is_file(),
                "STUDIOFS_TEST_REDIS_ENV_FILE does not name a file"
            );
            dotenvy::from_path(&path).expect("STUDIOFS_TEST_REDIS_ENV_FILE must parse");
        }
        let path = root.join(".env");
        if path.is_file() {
            dotenvy::from_path(&path).expect("the workspace .env must parse");
        }
    });
    match std::env::var(URL_ENV) {
        Ok(url) if !url.trim().is_empty() => url,
        Ok(_) => panic!("{URL_ENV} is empty; set it to a test Redis server"),
        Err(std::env::VarError::NotPresent) => panic!(
            "{URL_ENV} is not set in the environment or the workspace .env; \
             start tools/redis-test/start-redis-test-server.sh or export it"
        ),
        Err(std::env::VarError::NotUnicode(_)) => panic!("{URL_ENV} is not valid UTF-8"),
    }
}

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn check(condition: bool, message: &str) -> TestResult {
    if condition {
        Ok(())
    } else {
        Err(message.into())
    }
}

/// Provisions and exercises one volume under `prefix`. Errors never echo the URL.
/// A volume seeded with its head-0 checkpoint the way `studiofs init` seeds it.
struct SeededVolume {
    admin: RedisMetadataAdminBackend,
    volume_id: i64,
    name: String,
    volume_uuid: String,
    checkpoint: Vec<u8>,
}

async fn seeded_volume(url: &str, prefix: &str) -> TestResult<SeededVolume> {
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
    Ok(SeededVolume {
        admin,
        volume_id,
        name,
        volume_uuid,
        checkpoint,
    })
}

async fn run_admin_flow(url: &str, prefix: &str) -> TestResult {
    let SeededVolume {
        mut admin,
        volume_id,
        name,
        volume_uuid,
        checkpoint,
    } = seeded_volume(url, prefix).await?;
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
    let moved = DestroyTarget::from_stored(serde_json::to_vec(&moved)?)?;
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
    // A concurrent second destroy of the same volume needs no claim: its
    // fence is idempotent, it owns this volume's payload, and
    // whichever finishes first releases the identity; the other then finishes
    // its unlink without releasing anything.
    let mut rival = RedisMetadataAdminBackend::connect(url, prefix)
        .await
        .map_err(|_| "cannot connect the rival admin backend")?;
    check(
        matches!(
            rival.begin_volume_destroy(volume_id, &target).await?,
            VolumeDestroyStart::OwnsPayload
        ),
        "a concurrent destroy of the same volume was refused",
    )?;
    check(
        rival.delete_volume(volume_id).await? == 1,
        "delete did not remove the volume identity",
    )?;
    check(
        !admin.volume_name_exists(&name).await?,
        "the finished destroy did not release the name",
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
/// fenced must write nothing and keep the name registered.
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
    // The expiry must stay a canonical Lua integer (below 2^53); a larger value
    // parses as no expiry, and the claim would then treat the lease as expired.
    let lease_expires_at_ms = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis(),
    )? + 3_600_000;
    redis::cmd("HSET")
        .arg(&keys.chk_lease)
        .arg("owner")
        .arg("crash-blocker")
        .arg("fencing_token")
        .arg(1)
        .arg("expires_at_ms")
        .arg(lease_expires_at_ms)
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
        "destroy did not fence the unseeded volume",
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

const CUTOVER_FEATURE: &str = "metadata.cutover.v1";

fn cutover(phase: CutoverPhase, roles: &[CapabilityRole]) -> CutoverRequest {
    CutoverRequest {
        feature: CUTOVER_FEATURE.to_owned(),
        phase,
        roles: roles.iter().copied().collect::<BTreeSet<_>>(),
        write_requirement: None,
        offline_client_policy: OfflineClientPolicy::BlockUnknownWork,
    }
}

/// Writes a live client session as `sfs_register_session` stores it.
async fn put_session(
    conn: &mut redis::aio::MultiplexedConnection,
    keys: &VolumeKeys,
    session_id: Uuid,
    read: &[&str],
    policy_epoch: u64,
) -> TestResult {
    let now = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis(),
    )?;
    let lease = now + 600_000;
    let record = serde_json::json!({
        "owner": "live-cutover-owner",
        "build": "0.2.7",
        "capabilities": {
            "volume_format_min": CURRENT_FORMAT_VERSION,
            "volume_format_max": CURRENT_FORMAT_VERSION,
            "write_requirement_max": 1,
            "read": read,
            "write": ["event.codec.v1", "payload.stfs.v3", "payload.sfec.v1"],
            "maintain": ["maintenance.payload_gc.v2"],
        },
        "policy_epoch": policy_epoch,
        "fencing_token": 1,
        "heartbeat_at_ms": now,
        "lease_expires_at_ms": lease,
        "active": true,
    });
    redis::cmd("HSET")
        .arg(&keys.sess_data)
        .arg(session_id.to_string())
        .arg(record.to_string())
        .query_async::<()>(&mut *conn)
        .await?;
    redis::cmd("ZADD")
        .arg(&keys.sess_exp)
        .arg(lease)
        .arg(session_id.to_string())
        .query_async::<()>(&mut *conn)
        .await?;
    Ok(())
}

/// `meta.publication_epoch` and `proto.policy_epoch` (0 when `proto` is absent).
async fn stored_epochs(
    conn: &mut redis::aio::MultiplexedConnection,
    keys: &VolumeKeys,
) -> TestResult<(u64, u64)> {
    let meta: Option<u64> = redis::cmd("HGET")
        .arg(&keys.meta)
        .arg("publication_epoch")
        .query_async(&mut *conn)
        .await?;
    let proto: Option<u64> = redis::cmd("HGET")
        .arg(&keys.proto)
        .arg("policy_epoch")
        .query_async(&mut *conn)
        .await?;
    Ok((
        meta.ok_or("meta has no publication_epoch")?,
        proto.unwrap_or(0),
    ))
}

/// Expand, Migrate, Activate, Deactivate and Contract on a Redis volume
/// (SFS-1170), with the PostgreSQL workflow's blockers, retry and fencing.
async fn run_cutover_flow(url: &str, prefix: &str) -> TestResult {
    let SeededVolume {
        mut admin,
        volume_id,
        volume_uuid,
        ..
    } = seeded_volume(url, prefix).await?;
    let keys = VolumeKeys::new(&RedisKeyPrefix::new(prefix)?, volume_id)?;
    let client = redis::Client::open(url).map_err(|_| "invalid test Redis URL")?;
    let mut conn = client
        .get_multiplexed_async_connection()
        .await
        .map_err(|_| "cannot connect to the test Redis server")?;
    let mut actor = ClientCapabilities::for_backend(MetadataBackend::RedisCompatible);
    actor.read.insert(CUTOVER_FEATURE);
    let local = CutoverLocalState::default();
    let expand = cutover(CutoverPhase::Expand, &[]);

    // A stale binding whose id now names another volume is refused, read and write.
    let stranger = Uuid::new_v4().to_string();
    check(
        matches!(
            admin
                .inspect_feature_cutover(volume_id, &stranger, &expand, &actor, &local)
                .await,
            Err(MetaError::UuidMismatch { .. })
        ) && matches!(
            admin
                .execute_feature_cutover(
                    volume_id, &stranger, None, &expand, &actor, "live", &local
                )
                .await,
            Err(MetaError::UuidMismatch { .. })
        ),
        "a cutover accepted a volume with another UUID",
    )?;
    let dry = admin
        .inspect_feature_cutover(volume_id, &volume_uuid, &expand, &actor, &local)
        .await?;
    check(
        dry.is_ready() && (dry.current_epoch, dry.next_epoch) == (0, 1),
        "expand dry run is not ready at epoch 0 -> 1",
    )?;
    check(
        stored_epochs(&mut conn, &keys).await? == (0, 0),
        "the dry run changed the policy",
    )?;

    admin
        .execute_feature_cutover(
            volume_id,
            &volume_uuid,
            Some(0),
            &expand,
            &actor,
            "live",
            &local,
        )
        .await?;
    check(
        stored_epochs(&mut conn, &keys).await? == (1, 1),
        "expand did not advance meta and proto to epoch 1",
    )?;
    // A retry after an ambiguous reply reconciles instead of applying twice.
    let retry = admin
        .execute_feature_cutover(
            volume_id,
            &volume_uuid,
            None,
            &expand,
            &actor,
            "live",
            &local,
        )
        .await?;
    check(
        retry.next_epoch == 1 && stored_epochs(&mut conn, &keys).await? == (1, 1),
        "an expand retry advanced the epoch again",
    )?;
    check(
        matches!(
            admin
                .execute_feature_cutover(
                    volume_id,
                    &volume_uuid,
                    Some(0),
                    &expand,
                    &actor,
                    "live",
                    &local
                )
                .await,
            Err(MetaError::VolumeProtocolRejected(
                ProtocolRejection::EpochConflict {
                    expected: 0,
                    found: 1
                }
            ))
        ),
        "a stale expected epoch was not an epoch conflict",
    )?;
    admin
        .execute_feature_cutover(
            volume_id,
            &volume_uuid,
            Some(1),
            &cutover(CutoverPhase::Migrate, &[]),
            &actor,
            "live",
            &local,
        )
        .await?;

    // A live session without the feature blocks Activate.
    let session = Uuid::new_v4();
    let baseline_read = [
        "event.codec.v1",
        "payload.stfs.v2",
        "payload.stfs.v3",
        "payload.sfec.v1",
    ];
    put_session(&mut conn, &keys, session, &baseline_read, 2).await?;
    // The init seed left an expired session without the feature; like the
    // PostgreSQL test, the operator accepts fencing it on reconnect.
    let activate = CutoverRequest {
        offline_client_policy: OfflineClientPolicy::AcceptFence,
        ..cutover(CutoverPhase::Activate, &[CapabilityRole::Read])
    };
    check(
        admin
            .inspect_feature_cutover(
                volume_id,
                &volume_uuid,
                &cutover(CutoverPhase::Activate, &[CapabilityRole::Read]),
                &actor,
                &local,
            )
            .await?
            .blockers
            .iter()
            .any(|blocker| matches!(blocker, CutoverBlocker::ExpiredUnsupportedSession { .. })),
        "an expired unsupported session alone did not block activation",
    )?;
    let blocked = admin
        .inspect_feature_cutover(volume_id, &volume_uuid, &activate, &actor, &local)
        .await?;
    check(
        blocked.blockers.iter().any(|blocker| matches!(
            blocker,
            CutoverBlocker::ActiveUnsupportedSession { session_id, .. } if *session_id == session
        )),
        "the unsupported live session is not an activation blocker",
    )?;
    check(
        matches!(
            admin
                .execute_feature_cutover(
                    volume_id,
                    &volume_uuid,
                    Some(2),
                    &activate,
                    &actor,
                    "live",
                    &local
                )
                .await,
            Err(MetaError::VolumeProtocolRejected(
                ProtocolRejection::CutoverRefused(_)
            ))
        ),
        "activation admitted an unsupported live session",
    )?;

    // A session the readiness read did not observe refuses the atomic script.
    let head: Vec<u64> = redis::cmd("HMGET")
        .arg(&keys.meta)
        .arg("version")
        .arg("checkpoint_version")
        .query_async(&mut conn)
        .await?;
    // The stored policy is complete; resubmitting it isolates the guard under test.
    let policy: String = redis::cmd("HGET")
        .arg(&keys.proto)
        .arg("requirements_json")
        .query_async(&mut conn)
        .await?;
    let drift = |volume_uuid: &str, requirements_json: &str, sessions: Vec<(String, u64)>| {
        LuaCutoverRequest {
            volume_uuid: volume_uuid.to_owned(),
            expected_epoch: 2,
            expected_head_version: head[0],
            expected_checkpoint_version: head[1],
            check_maintenance: true,
            check_snapshot_jobs: true,
            write_requirement: 1,
            requirements_json: requirements_json.to_owned(),
            actor_id: "live".to_owned(),
            sessions,
        }
    };
    let refused = async |request: LuaCutoverRequest,
                         conn: &mut redis::aio::MultiplexedConnection|
           -> TestResult<SharedMetadataError> {
        let reply = execute_feature_cutover_cmd(&keys, &request)
            .query_async::<redis::Value>(conn)
            .await?;
        decode_execute_feature_cutover_reply(reply)
            .err()
            .ok_or_else(|| "the script committed a refused cutover".into())
    };
    // The script re-checks the UUID itself, before any other guard.
    check(
        matches!(
            refused(drift(&stranger, &policy, Vec::new()), &mut conn).await?,
            SharedMetadataError::Integrity { .. }
        ),
        "the script accepted a volume with another UUID",
    )?;
    // A policy Rust readers would reject is never committed.
    check(
        matches!(
            refused(
                drift(&volume_uuid, r#"{"maintain":[]}"#, Vec::new()),
                &mut conn
            )
            .await?,
            SharedMetadataError::Integrity { .. }
        ),
        "the script accepted an incomplete policy",
    )?;
    // cjson loses empty-container kinds and float-vs-integer, so build each
    // malformed variant from the canonical text (re-serializing would reorder).
    let (_, after_read) = policy
        .split_once(",\"write\":")
        .ok_or("stored policy has no write set")?;
    let (before_features, _) = policy
        .split_once(",\"features\":")
        .ok_or("stored policy has no feature map")?;
    let malformed = [
        format!("{{\"read\":[1],\"write\":{after_read}"),
        format!("{{\"read\":{{}},\"write\":{after_read}"),
        format!("{before_features},\"features\":[]}}"),
        policy.replacen(",\"schema\":", ".0,\"schema\":", 1),
        policy.replacen("\"read\":", " \"read\":", 1),
    ];
    for bad_policy in &malformed {
        check(
            matches!(
                refused(drift(&volume_uuid, bad_policy, Vec::new()), &mut conn).await?,
                SharedMetadataError::Integrity { .. }
            ),
            "the script accepted a policy with a malformed requirement shape",
        )?;
    }
    // A repeated id must not stand in for a session the CAS omits.
    check(
        matches!(
            refused(
                drift(
                    &volume_uuid,
                    &policy,
                    vec![(session.to_string(), 1), (session.to_string(), 1)]
                ),
                &mut conn
            )
            .await?,
            SharedMetadataError::Integrity { .. }
        ),
        "the script accepted a duplicate session id",
    )?;
    check(
        matches!(
            refused(drift(&volume_uuid, &policy, Vec::new()), &mut conn).await?,
            SharedMetadataError::Unavailable { .. }
        ),
        "the script committed over an unobserved live session",
    )?;
    // Observing only the live session is not enough: the expired init-seed
    // session, which readiness also judged, must be pinned too.
    check(
        matches!(
            refused(
                drift(&volume_uuid, &policy, vec![(session.to_string(), 1)]),
                &mut conn
            )
            .await?,
            SharedMetadataError::Unavailable { .. }
        ),
        "the script ignored an unobserved inactive session",
    )?;
    check(
        stored_epochs(&mut conn, &keys).await? == (2, 2),
        "a refused cutover changed the epoch",
    )?;

    // Upgraded to the feature, the session no longer blocks. Activation then
    // fences every writer still stamped with the old epoch.
    let mut upgraded_read = baseline_read.to_vec();
    upgraded_read.push(CUTOVER_FEATURE);
    put_session(&mut conn, &keys, session, &upgraded_read, 2).await?;
    let active = admin
        .execute_feature_cutover(
            volume_id,
            &volume_uuid,
            Some(2),
            &activate,
            &actor,
            "live",
            &local,
        )
        .await?;
    check(
        active
            .proposed
            .as_ref()
            .and_then(|p| p.requirements.features.get(CUTOVER_FEATURE))
            == Some(&FeatureState::Required)
            && stored_epochs(&mut conn, &keys).await? == (3, 3),
        "activation did not require the feature at epoch 3",
    )?;
    let stale = validate_publication_session_cmd(
        [&keys.meta, &keys.proto, &keys.sess_data],
        &PublicationFence {
            expected_format_version: CURRENT_FORMAT_VERSION,
            write_requirement: 1,
            policy_epoch: 2,
            session_id: session,
            session_owner: "live-cutover-owner".to_owned(),
            session_fencing_token: 1,
        },
    )
    .query_async::<redis::Value>(&mut conn)
    .await?;
    check(
        matches!(
            decode_validate_reply(stale),
            Err(SharedMetadataError::PublicationFenced(
                PublicationFenceReason::PolicyEpochStale {
                    expected: 2,
                    found: 3
                }
            ))
        ),
        "a writer from before activation can still publish",
    )?;

    // Roll back before Contract, then retire the feature explicitly.
    let deactivate = cutover(CutoverPhase::Deactivate, &[]);
    for (epoch, request) in [
        (3, &deactivate),
        (4, &deactivate),
        (5, &cutover(CutoverPhase::Contract, &[])),
    ] {
        admin
            .execute_feature_cutover(
                volume_id,
                &volume_uuid,
                Some(epoch),
                request,
                &actor,
                "live",
                &local,
            )
            .await?;
    }
    let retired = admin
        .inspect_feature_cutover(volume_id, &volume_uuid, &deactivate, &actor, &local)
        .await?;
    check(
        retired.current.requirements.features.get(CUTOVER_FEATURE) == Some(&FeatureState::Retired)
            && !retired.is_ready(),
        "a contracted feature can be deactivated again",
    )?;
    let history: usize = redis::cmd("HLEN")
        .arg(&keys.proto_hist)
        .query_async(&mut conn)
        .await?;
    check(
        history == 6,
        "proto:hist does not hold one record per cutover",
    )?;

    // Brackets and quotes inside a feature name are string content, not JSON
    // structure: a name PostgreSQL accepts must not be refused here.
    let odd = "odd}[name\"x";
    actor.read.insert(odd);
    let expand_odd = CutoverRequest {
        feature: odd.to_owned(),
        ..cutover(CutoverPhase::Expand, &[])
    };
    admin
        .execute_feature_cutover(
            volume_id,
            &volume_uuid,
            Some(6),
            &expand_odd,
            &actor,
            "live",
            &local,
        )
        .await?;
    check(
        stored_epochs(&mut conn, &keys).await? == (7, 7),
        "expanding a feature with brackets in its name did not commit",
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
    let url = redis_url();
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
    let url = redis_url();
    let prefix = format!("sfs:test:{}", Uuid::new_v4());

    let flow = run_interrupted_init_flow(&url, &prefix).await;
    let cleanup = delete_prefix_keys(&url, &prefix).await;

    flow.expect("interrupted init reclaim");
    cleanup.expect("delete test keys");
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL pointing at a Redis-compatible server"]
async fn redis_init_stopped_after_reservation_is_reclaimed() {
    let url = redis_url();
    let prefix = format!("sfs:test:{}", Uuid::new_v4());

    let flow = run_reserved_only_flow(&url, &prefix).await;
    let cleanup = delete_prefix_keys(&url, &prefix).await;

    flow.expect("reserved-only reclaim");
    cleanup.expect("delete test keys");
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL pointing at a Redis-compatible server"]
async fn redis_reclaim_never_adopts_a_destroy_fence() {
    let url = redis_url();
    let prefix = format!("sfs:test:{}", Uuid::new_v4());

    let flow = run_reclaim_after_destroy_fence_flow(&url, &prefix).await;
    let cleanup = delete_prefix_keys(&url, &prefix).await;

    flow.expect("reclaim after destroy fence");
    cleanup.expect("delete test keys");
}

#[tokio::test]
#[ignore = "requires STUDIOFS_TEST_REDIS_URL pointing at a Redis-compatible server"]
async fn redis_feature_cutover_matches_the_postgres_workflow() {
    let url = redis_url();
    let prefix = format!("sfs:test:{}", Uuid::new_v4());

    let flow = run_cutover_flow(&url, &prefix).await;
    let cleanup = delete_prefix_keys(&url, &prefix).await;

    flow.expect("Redis feature cutover");
    cleanup.expect("delete test keys");
}
