//! `studiofs destroy` — permanently delete a volume.

use crate::cli::cache_layout::describe_cache_layout_state;
use clap::Args;
use std::io::{self, Write};
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use studiofs_cache::runtime::{LocalPayloadRuntimeDetection, detect_cache_backends};
use studiofs_data::{DataStore, DataStoreConfig, store::DataError};
use studiofs_meta::engine::MetaError;
use studiofs_meta::shared_metadata::admin::{
    DESTROY_CLAIM_RENEW_INTERVAL, DESTROY_CLAIM_SEND_WINDOW, DestroyTarget,
    SharedMetadataAdminBackend, VolumeDestroyStart,
};
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use tracing::warn;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DestroyMode {
    Full,
    LocalOnly,
}

impl DestroyMode {
    const fn should_remove_remote(self) -> bool {
        matches!(self, Self::Full)
    }
}

#[derive(Debug, Error)]
pub enum DestroyError {
    #[error("volume metadata not found at {path}")]
    MetadataMissing { path: String },

    #[error("metadata operation failed: {0}")]
    Meta(#[from] MetaError),

    #[error("data store operation failed: {0}")]
    DataStore(#[from] DataError),

    #[error("shared metadata operation failed: {}", super::utils::shared_admin_detail(.0))]
    Postgres(MetaError),

    #[error(transparent)]
    PostgresConnection(MetaError),

    #[error("object store operation failed: {0}")]
    ObjectStore(#[from] opendal::Error),

    #[error("input/output error: {0}")]
    Io(#[from] io::Error),
}

type DestroyResult<T> = std::result::Result<T, DestroyError>;

#[derive(Debug, Args)]
#[command(about = "Permanently destroy a volume")]
#[command(long_about = "\
Permanently destroy a volume, deleting all data objects from S3, removing the \
shared metadata for that volume (PostgreSQL or Redis-compatible), and deleting \
local metadata/cache for this client.

A Redis-backed volume shows the S3 binding stored in Redis before confirmation, \
then is claimed, fenced against new writers and verified against that binding \
before any S3 object is deleted; a live client session or a concurrent destroy \
refuses. Rerunning an interrupted destroy resumes it (once a crashed run's \
claim has expired).

WARNING: This action is irreversible.")]
pub(crate) struct DestroyArgs {
    /// Volume name to destroy
    name: String,

    /// Remove only local cache/config; keep remote metadata and data.
    #[arg(long)]
    local: bool,
}

impl DestroyArgs {
    pub(crate) fn dispatch(self) -> anyhow::Result<()> {
        let meta_dir = super::utils::get_default_meta_dir(&self.name)?;
        let mode = if self.local {
            DestroyMode::LocalOnly
        } else {
            DestroyMode::Full
        };
        run(&self.name, &meta_dir, mode)?;
        Ok(())
    }
}

fn describe_destroy_cache_scope(detection: Option<&LocalPayloadRuntimeDetection>) -> &'static str {
    if let Some(detection) = detection {
        if detection.runtime_backend().is_some() {
            "local cleanup removes the entire metadata directory (`meta_dir`), including the default cache root and its active UUID-scoped local-cache runtime"
        } else {
            "local cleanup removes the entire metadata directory (`meta_dir`), including any default cache-root contents under it"
        }
    } else {
        "local cleanup removes the entire metadata directory (`meta_dir`); local cache layout state could not be inspected"
    }
}

fn prompt_and_read_line(prompt: &str) -> DestroyResult<String> {
    print!("{}", prompt);
    io::stdout().flush()?;

    let mut input = String::new();
    io::stdin().read_line(&mut input)?;

    Ok(input.trim().to_string())
}

pub fn run(name: &str, meta_dir: &Path, mode: DestroyMode) -> DestroyResult<()> {
    // 1. Check if volume exists (metadata DB)
    let db_path = meta_dir.join(format!("{name}.db"));
    if !db_path.exists() {
        warn!("volume metadata not found at {:?}", db_path);
        return Err(DestroyError::MetadataMissing {
            path: db_path.display().to_string(),
        });
    }

    // 2. Read the format locally.  Local-only cleanup must not open a
    // PostgreSQL-backed metadata engine or touch remote services.
    let mut redis_target = RedisTarget::NotRedis;
    let format_info = match mode {
        DestroyMode::LocalOnly => {
            match studiofs_meta::RedbMetaEngine::read_format_info_readonly(&db_path) {
                Ok(info) => Some(info),
                Err(err) => {
                    warn!(
                        error = %err,
                        "local metadata format is unavailable; repair or cleanup will wait for confirmation"
                    );
                    None
                }
            }
        }
        DestroyMode::Full => {
            // A Redis volume is not opened as a mounted engine here: its writer
            // session lease would block the fence, and a retry must work on a
            // volume an interrupted destroy already fenced. Its shared format is
            // read (without writing) before confirmation, so the operator confirms
            // the S3 binding that is deleted; the fence re-verifies it.
            if let Ok(info) = studiofs_meta::RedbMetaEngine::read_format_info_readonly(&db_path)
                && info.metadata.backend == studiofs_meta::MetadataBackend::RedisCompatible
            {
                match crate::runtime_bridge::block_on(read_redis_target(&info)) {
                    Err(DestroyError::Postgres(MetaError::UuidMismatch { local, remote })) => {
                        print_uuid_mismatch_advice(name, &local, &remote);
                        return Ok(());
                    }
                    result => redis_target = result?,
                }
                Some(info)
            } else {
                let options = studiofs_meta::MetaOpenOptions {
                    background_poll: false,
                    ..Default::default()
                };
                let live_meta = studiofs_meta::open_meta_engine_with_options(&db_path, options)?;
                if let Err(e) = live_meta.check_consistency() {
                    let cleanup = super::utils::format_cleanup_command(name);
                    match e {
                        studiofs_meta::engine::MetaError::UuidMismatch { local, remote } => {
                            print_uuid_mismatch_advice(name, &local, &remote);
                            return Ok(());
                        }
                        _ => {
                            println!(
                                "Warning: Could not verify disk identity (remote database is unreachable)."
                            );
                            println!(
                                "If you want to remove the local configuration and metadata only, use the --local flag."
                            );
                            println!("Suggested command: {cleanup}");
                            return Ok(());
                        }
                    }
                }
                Some(live_meta.get_format_info()?)
            }
        }
    };
    let default_cache_root = format_info
        .as_ref()
        .map(|info| meta_dir.join("cache").join(&info.uuid));
    let cache_backend_detection = match default_cache_root.as_deref() {
        Some(default_cache_root) => match detect_cache_backends(default_cache_root) {
            Ok(detection) => Some(detection),
            Err(error) => {
                println!(
                    "Warning: Failed to inspect local cache layout state at '{}': {error}",
                    default_cache_root.display()
                );
                None
            }
        },
        None => None,
    };

    // 3. Confirm with user
    println!("WARNING: You are about to DESTROY volume '{}'.", name);
    if mode == DestroyMode::LocalOnly {
        println!("This will permanently delete local metadata only:");
        println!("  1. Local metadata files at {:?}", meta_dir);
        println!("Remote data and remote metadata will be kept.");
    } else {
        let format_info = format_info.as_ref().ok_or(MetaError::NotFormatted)?;
        println!("This will permanently delete:");
        match &redis_target {
            // The shared format, not the local copy: `studiofs umeta` changes it.
            RedisTarget::Present(target) => {
                println!("  1. {}", describe_payload_scope(target.format()));
            }
            RedisTarget::Gone => println!(
                "  1. Nothing remote: the Redis volume is already gone (an earlier destroy finished)."
            ),
            RedisTarget::NotRedis => {
                println!("  1. {}", describe_payload_scope(format_info));
            }
        }
        println!("  2. Local metadata files at {:?}", meta_dir);
    }
    if let Some(default_cache_root) = default_cache_root.as_deref() {
        println!("  Default cache root: {}", default_cache_root.display());
    } else {
        println!("  Default cache root: unavailable (local format metadata unreadable)");
    }
    println!(
        "  Cache layout state: {}",
        describe_cache_layout_state(cache_backend_detection.as_ref())
    );
    if let Some(detection) = cache_backend_detection.as_ref() {
        println!(
            "  Local cache index: {} ({})",
            detection.layout.redb_index_path.display(),
            if detection.index_exists {
                "present"
            } else {
                "absent"
            }
        );
        println!(
            "  Local cache upload: {} ({})",
            detection.layout.upload_stage_objects_dir.display(),
            if detection.upload_objects_dir_exists {
                "present"
            } else {
                "absent"
            }
        );
    }
    println!(
        "  Cleanup scope: {}.",
        describe_destroy_cache_scope(cache_backend_detection.as_ref())
    );
    println!(
        "NOTE: Custom local data cache directories are not auto-detected and will NOT be removed."
    );
    println!("WARNING: If this volume used a non-default cache_dir, remove that path manually.");
    if let Some(format_info) = format_info.as_ref() {
        println!(
            "After destroy, remove local cache manually for volume UUID '{}'.",
            format_info.uuid
        );
    }
    println!();

    if !prompt_and_read_line("Do you want to proceed? [y/N]: ")?.eq_ignore_ascii_case("y") {
        println!("Aborting.");
        return Ok(());
    }

    let confirm_name = prompt_and_read_line(&format!(
        "To confirm, please type the volume name '{}' again: ",
        name
    ))?;
    if confirm_name != name {
        println!("Confirmation failed. Aborting.");
        return Ok(());
    }

    println!("Acquiring exclusive local metadata ownership; remote peers are not stopped.");
    // Hold the same-database mount exclusion through remote cleanup. Only
    // local-only mode defers its writable open (and any redb repair) until here.
    let local_meta_owner = studiofs_meta::RedbMetaEngine::open(&db_path).inspect_err(|_| {
        eprintln!(
            "Failed to open the local metadata database for exclusive use (see the error below). If another local process is using this database, unmount the volume or close that process before retrying."
        );
    })?;

    if mode.should_remove_remote() {
        let format_info = format_info.as_ref().ok_or(MetaError::NotFormatted)?;
        println!("Deleting data from S3 and metadata backends...");
        let redis = format_info.metadata.redis.is_some();
        match crate::runtime_bridge::block_on(delete_remote_state(format_info, &redis_target)) {
            // Only the Redis fence verifies identity before deleting S3 data.
            Err(DestroyError::Postgres(MetaError::UuidMismatch { local, remote })) if redis => {
                print_uuid_mismatch_advice(name, &local, &remote);
                return Ok(());
            }
            result => result?,
        }
        println!("✓ Remote metadata and data deleted.");
    }

    // 5. Delete metadata directory
    println!("Deleting local metadata files...");
    if meta_dir.exists() {
        drop(local_meta_owner);
        std::fs::remove_dir_all(meta_dir)?;
    }

    println!("✓ Local metadata files deleted.");
    if let Some(format_info) = format_info.as_ref() {
        println!(
            "Reminder: remove custom local cache directories for volume UUID '{}'.",
            format_info.uuid
        );
    }
    if mode == DestroyMode::LocalOnly {
        println!("Volume '{}' detached locally.", name);
    } else {
        println!("Volume '{}' destroyed successfully.", name);
    }

    Ok(())
}

/// The shared Redis format a full destroy showed for confirmation.
enum RedisTarget {
    /// Not a Redis volume (or `--local`): nothing was read remotely.
    NotRedis,
    /// The stored shared format; the payload is deleted under exactly this.
    Present(Box<DestroyTarget>),
    /// An earlier destroy already finished remotely; only local cleanup is left.
    Gone,
}

/// What a full destroy deletes from S3. Never prints credentials; an endpoint
/// carrying userinfo, a query or a fragment is hidden.
fn describe_payload_scope(format: &studiofs_meta::FormatInfo) -> String {
    let endpoint = if format.endpoint.contains(['@', '?', '#']) {
        "<redacted>"
    } else {
        format.endpoint.as_str()
    };
    format!(
        "All data in S3 bucket '{}' at endpoint '{endpoint}' with prefix '{}/'",
        format.bucket, format.name
    )
}

/// Reads the stored shared format of a Redis volume, writing nothing, and
/// checks that it names this volume.
async fn read_redis_target(format_info: &studiofs_meta::FormatInfo) -> DestroyResult<RedisTarget> {
    let Some(redis) = &format_info.metadata.redis else {
        return Ok(RedisTarget::NotRedis);
    };
    let mut admin = studiofs_meta::open_redis_volume_admin(redis)
        .await
        .map_err(DestroyError::PostgresConnection)?;
    let read = admin
        .read_volume_destroy_target(redis.volume_id, &format_info.uuid)
        .await
        .map_err(DestroyError::Postgres);
    let closed = close_redis_admin(admin).await;
    let target = match read? {
        Some(target) => target,
        None => {
            closed?;
            return Ok(RedisTarget::Gone);
        }
    };
    closed?;
    if target.format().name != format_info.name {
        return Err(DestroyError::Postgres(MetaError::Storage(format!(
            "shared format names volume {:?}, not {:?}; refusing to delete",
            target.format().name,
            format_info.name
        ))));
    }
    Ok(RedisTarget::Present(Box::new(target)))
}

async fn close_redis_admin(admin: Box<dyn SharedMetadataAdminBackend>) -> DestroyResult<()> {
    tokio::time::timeout(Duration::from_secs(30), admin.close())
        .await
        .map_err(|_| MetaError::Timeout("close redis connection timed out after 30s".to_owned()))
        .and_then(|result| result)
        .map_err(DestroyError::Postgres)
}

fn print_uuid_mismatch_advice(name: &str, local: &str, remote: &str) {
    println!(
        "Warning: Local disk UUID does not match the remote database. You might be trying to destroy a recreated disk that you haven't discovered yet."
    );
    println!("Remote UUID: {remote}");
    println!("Local UUID:  {local}");
    println!("\nDo you want to only remove the local stale configuration?");
    println!(
        "Suggested command: {}",
        super::utils::format_cleanup_command(name)
    );
}

async fn delete_volume_data(format_info: &studiofs_meta::FormatInfo) -> DestroyResult<()> {
    let ds = DataStore::new(&DataStoreConfig::from(format_info))?;
    ds.delete_volume_data().await?;
    println!("✓ S3 data deleted.");
    Ok(())
}

async fn delete_remote_state(
    format_info: &studiofs_meta::FormatInfo,
    redis_target: &RedisTarget,
) -> DestroyResult<()> {
    if let Some(redis) = &format_info.metadata.redis {
        return match redis_target {
            RedisTarget::Present(target) => delete_redis_volume(target, redis).await,
            RedisTarget::Gone => {
                println!("The remote Redis volume is already gone; nothing remote to delete.");
                Ok(())
            }
            RedisTarget::NotRedis => Err(DestroyError::Postgres(MetaError::NotFormatted)),
        };
    }
    delete_volume_data(format_info).await?;

    if let Some(pg) = &format_info.metadata.postgres {
        println!("Deleting PostgreSQL metadata...");
        delete_postgres_metadata(&pg.url, pg.volume_id).await?;
        println!("✓ PostgreSQL metadata deleted.");
    }

    if let Some(remote) = &format_info.metadata.remote {
        delete_remote_manifests(remote, &format_info.name, &format_info.uuid).await?;
    }

    Ok(())
}

/// Claims and fences the Redis volume (verifying that its stored format is still
/// the confirmed `target` and refusing a live session) before any S3 object is
/// deleted, deletes the payload under `target` while renewing the claim, then
/// deletes its metadata keys. Every step repeats safely, so rerunning an
/// interrupted destroy resumes it.
async fn delete_redis_volume(
    target: &DestroyTarget,
    redis: &studiofs_meta::schema::RedisConfig,
) -> DestroyResult<()> {
    let mut admin = studiofs_meta::open_redis_volume_admin(redis)
        .await
        .map_err(DestroyError::PostgresConnection)?;
    let result = async {
        println!("Claiming and fencing Redis metadata against new writers...");
        let claimed_at = Instant::now();
        let start = admin
            .begin_volume_destroy(redis.volume_id, target)
            .await
            .map_err(DestroyError::Postgres)?;
        match start {
            VolumeDestroyStart::OwnsPayload => {
                delete_payload_under_claim(admin.as_mut(), redis.volume_id, target, claimed_at)
                    .await?;
            }
            // The registry no longer names this volume: an earlier run released
            // it after deleting the S3 data, and the prefix may now belong to a
            // replacement volume.
            VolumeDestroyStart::PayloadNotOwned => {
                println!("S3 prefix is not owned by this volume any more; skipped.");
            }
            VolumeDestroyStart::RemoteGone => {
                println!("The remote Redis volume is already gone; nothing remote to delete.");
                return Ok(());
            }
        }
        println!("Deleting Redis metadata...");
        admin
            .delete_volume(redis.volume_id)
            .await
            .map_err(DestroyError::Postgres)?;
        println!("✓ Redis metadata deleted.");
        Ok(())
    }
    .await;
    let closed = close_redis_admin(admin).await;
    result.and(closed)
}

/// Deletes the payload under the confirmed `target` while renewing the destroy
/// claim every [`DESTROY_CLAIM_RENEW_INTERVAL`]. A batch is sent only within
/// [`DESTROY_CLAIM_SEND_WINDOW`] of the last confirmed renewal (timed from when
/// that request was sent) and must finish inside what is left of it, so no
/// request is in flight once another destroy could take the claim over.
async fn delete_payload_under_claim(
    admin: &mut dyn SharedMetadataAdminBackend,
    volume_id: i64,
    target: &DestroyTarget,
    claimed_at: Instant,
) -> DestroyResult<()> {
    let store = DataStore::new(&DataStoreConfig::from(target.format()))?;
    let claim = Mutex::new(ClaimState::confirmed(claimed_at));
    let done = CancellationToken::new();
    let delete = async {
        let deleted = store
            .delete_volume_data_guarded(|| claim_send_window(&claim, Instant::now()))
            .await;
        done.cancel();
        deleted
    };
    let renew = async {
        loop {
            tokio::select! {
                () = done.cancelled() => return,
                () = tokio::time::sleep(DESTROY_CLAIM_RENEW_INTERVAL) => {}
            }
            let sent = Instant::now();
            let renewed = admin.renew_destroy_claim(volume_id).await;
            let mut state = claim
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match renewed {
                Ok(()) => *state = ClaimState::confirmed(sent),
                Err(error) => {
                    warn!(%error, "destroy claim renewal failed; stopping S3 deletion");
                    state.renewal_failed = true;
                    return;
                }
            }
        }
    };
    let (deleted, ()) = tokio::join!(delete, renew);
    deleted?;
    println!("✓ S3 data deleted.");
    Ok(())
}

/// The destroy claim as the payload deletion sees it.
#[derive(Clone, Copy, Debug)]
struct ClaimState {
    /// When the last confirmed claim or renewal request was sent.
    confirmed_at: Instant,
    renewal_failed: bool,
}

impl ClaimState {
    const fn confirmed(at: Instant) -> Self {
        Self {
            confirmed_at: at,
            renewal_failed: false,
        }
    }
}

/// How long the next delete batch may take, or the refusal that stops the
/// deletion: after a failed renewal, or once the send window is used up.
fn claim_send_window(claim: &Mutex<ClaimState>, now: Instant) -> Result<Duration, DataError> {
    let state = *claim
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    DESTROY_CLAIM_SEND_WINDOW
        .checked_sub(now.saturating_duration_since(state.confirmed_at))
        .filter(|left| !state.renewal_failed && !left.is_zero())
        .ok_or_else(|| {
            DataError::Storage(
                "the destroy claim could not be renewed in time; stopped deleting S3 objects. Rerun destroy to resume."
                    .to_owned(),
            )
        })
}

async fn delete_postgres_metadata(pg_url: &str, volume_id: i64) -> DestroyResult<()> {
    let mut admin = studiofs_meta::open_shared_metadata_admin(pg_url)
        .await
        .map_err(DestroyError::PostgresConnection)?;
    let deleted = admin
        .delete_volume(volume_id)
        .await
        .map_err(DestroyError::Postgres)?;
    tokio::time::timeout(std::time::Duration::from_secs(30), admin.close())
        .await
        .map_err(|_| MetaError::Timeout("close postgres connection timed out after 30s".to_owned()))
        .and_then(|result| result)
        .map_err(DestroyError::Postgres)?;

    tracing::debug!("Deleted postgres rows: {deleted}");

    Ok(())
}

async fn delete_remote_manifests(
    remote: &studiofs_meta::RemoteStoreConfig,
    volume_name: &str,
    volume_uuid: &str,
) -> DestroyResult<()> {
    let mut builder =
        studiofs_data::http::s3_static_builder(&remote.access_key, &remote.secret_key)
            .endpoint(&remote.endpoint)
            .bucket(&remote.bucket);

    if !remote.region.is_empty() {
        builder = builder.region(&remote.region);
    } else {
        builder = builder.region("us-east-1");
    }

    let op = studiofs_data::http::s3_operator(builder)?;
    let prefix = if remote.prefix.ends_with('/') {
        remote.prefix.clone()
    } else {
        format!("{}/", remote.prefix)
    };

    let primary_manifest_path = format!("{}manifest.json", prefix);
    delete_optional_manifest(&op, &primary_manifest_path).await;

    let legacy_manifest_by_name = format!("{}{}.manifest.json", prefix, volume_name);
    delete_optional_manifest(&op, &legacy_manifest_by_name).await;

    if !volume_uuid.is_empty() && volume_uuid != volume_name {
        let legacy_manifest_by_uuid = format!("{}{}.manifest.json", prefix, volume_uuid);
        delete_optional_manifest(&op, &legacy_manifest_by_uuid).await;
    }

    Ok(())
}

async fn delete_optional_manifest(operator: &opendal::Operator, path: &str) {
    if let Err(error) = operator.delete(path).await {
        warn!(%path, "failed to delete optional remote manifest (ignored)");
        warn!("{error}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use studiofs_cache::runtime::LocalPayloadLayout;

    fn detection(has_layout: bool) -> LocalPayloadRuntimeDetection {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        LocalPayloadRuntimeDetection {
            layout,
            index_exists: false,
            payload_objects_dir_exists: has_layout,
            upload_objects_dir_exists: has_layout,
            tmp_dir_exists: has_layout,
            index_dir_exists: has_layout,
        }
    }

    fn partial_detection() -> LocalPayloadRuntimeDetection {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path());
        LocalPayloadRuntimeDetection {
            layout,
            index_exists: false,
            payload_objects_dir_exists: false,
            upload_objects_dir_exists: false,
            tmp_dir_exists: false,
            index_dir_exists: true,
        }
    }

    #[test]
    fn destroy_cache_layout_state_labels_cover_layouts() {
        assert_eq!(describe_cache_layout_state(None), "unknown");
        assert_eq!(
            describe_cache_layout_state(Some(&detection(false))),
            "Local Payload Runtime not initialized"
        );
        assert_eq!(
            describe_cache_layout_state(Some(&detection(true))),
            "Local Payload Runtime ready"
        );
        assert_eq!(
            describe_cache_layout_state(Some(&partial_detection())),
            "Local Payload Runtime incomplete"
        );
    }

    #[test]
    fn destroy_cleanup_scope_is_layout_aware() {
        assert_eq!(
            describe_destroy_cache_scope(Some(&detection(true))),
            "local cleanup removes the entire metadata directory (`meta_dir`), including the default cache root and its active UUID-scoped local-cache runtime"
        );
        assert_eq!(
            describe_destroy_cache_scope(Some(&detection(false))),
            "local cleanup removes the entire metadata directory (`meta_dir`), including any default cache-root contents under it"
        );
        assert_eq!(
            describe_destroy_cache_scope(Some(&partial_detection())),
            "local cleanup removes the entire metadata directory (`meta_dir`), including any default cache-root contents under it"
        );
        assert_eq!(
            describe_destroy_cache_scope(None),
            "local cleanup removes the entire metadata directory (`meta_dir`); local cache layout state could not be inspected"
        );
    }

    fn sample_format(bucket: &str, endpoint: &str) -> studiofs_meta::FormatInfo {
        studiofs_meta::FormatInfo {
            format_version: studiofs_meta::CURRENT_FORMAT_VERSION,
            name: "vol".to_owned(),
            uuid: "uuid".to_owned(),
            endpoint: endpoint.to_owned(),
            bucket: bucket.to_owned(),
            access_key: "shown-access-key".to_owned(),
            secret_key: "shown-secret-key".to_owned(),
            region: "us-east-1".to_owned(),
            data_prefix: String::new(),
            metadata: studiofs_meta::schema::shared_metadata_config("redis://127.0.0.1:1/0", 1),
            encryption: studiofs_meta::EncryptionConfig::new(
                [0; studiofs_meta::ENCRYPTION_KEY_LENGTH],
            ),
            block_size: studiofs_meta::DEFAULT_BLOCK_SIZE,
        }
    }

    #[test]
    fn destroy_confirmation_shows_the_shared_binding_without_credentials() {
        let local = sample_format("local-bucket", "https://local.example");
        let shared = sample_format("shared-bucket", "https://shared.example");
        let target = DestroyTarget::new(shared, b"stored".to_vec());

        let shown = describe_payload_scope(target.format());

        assert_eq!(
            shown,
            "All data in S3 bucket 'shared-bucket' at endpoint 'https://shared.example' with prefix 'vol/'"
        );
        assert!(!shown.contains(&local.bucket), "{shown}");
        let hidden = describe_payload_scope(&sample_format("b", "https://key:pw@s3.example"));
        assert!(
            !hidden.contains("pw") && !hidden.contains("shown-"),
            "{hidden}"
        );
    }

    #[test]
    fn claim_send_window_stops_after_a_failed_renewal_or_a_stale_claim() {
        let start = Instant::now();
        let claim = Mutex::new(ClaimState::confirmed(start));
        let left = claim_send_window(&claim, start + Duration::from_secs(20)).unwrap();
        assert_eq!(left, DESTROY_CLAIM_SEND_WINDOW - Duration::from_secs(20));

        assert!(claim_send_window(&claim, start + DESTROY_CLAIM_SEND_WINDOW).is_err());

        // A failed renewal stops the next batch at once.
        claim.lock().unwrap().renewal_failed = true;
        let error = claim_send_window(&claim, start).unwrap_err();
        assert!(error.to_string().contains("Rerun destroy"), "{error}");
        assert!(
            DESTROY_CLAIM_SEND_WINDOW + DESTROY_CLAIM_RENEW_INTERVAL
                < studiofs_meta::shared_metadata::admin::DESTROY_CLAIM_TTL,
            "a lapsed claimant must stop well before its claim can be taken over"
        );
    }

    #[test]
    fn destroy_parses_local_flag() {
        let cli = crate::cli::parse_for_test(&["destroy", "vol", "--local"]).unwrap();
        match cli.command {
            crate::cli::Commands::Destroy(DestroyArgs { name, local }) => {
                assert_eq!(name, "vol");
                assert!(local);
            }
            other => panic!("expected Destroy, got {other:?}"),
        }
    }
}
