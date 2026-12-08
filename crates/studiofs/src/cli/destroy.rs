//! `studiofs destroy` — permanently delete a volume.

use crate::cli::cache_layout::describe_cache_layout_state;
use clap::Args;
use std::io::{self, Write};
use std::path::Path;
use std::time::Duration;
use studiofs_cache::runtime::{LocalPayloadRuntimeDetection, detect_cache_backends};
use studiofs_data::{
    DataStore, DataStoreConfig, VolumeMarkerBackend, VolumeMarkerClaim, store::DataError,
};
use studiofs_meta::engine::MetaError;
use studiofs_meta::shared_metadata::admin::{
    DestroyTarget, SharedMetadataAdminBackend, VolumeDestroyStart,
};
use thiserror::Error;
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

    /// A Redis volume whose S3 data prefix is not scoped by its UUID could share
    /// that prefix with a replacement volume of the same name, so a full destroy
    /// refuses before writing anything.
    #[error(
        "the Redis volume's S3 data prefix {prefix:?} is not scoped by its UUID; refusing a full destroy. Run `studiofs destroy --local` and remove its objects from the bucket manually"
    )]
    RedisPrefixNotUuidScoped { prefix: String },

    /// The bucket ownership marker at `<name>/.studiofs-volume` belongs to a
    /// different volume UUID, so full destroy refuses before deleting any object.
    #[error(
        "bucket ownership marker for volume '{name}' belongs to a different volume (UUID {owner_uuid}, backend: {owner_backend}; expected UUID {expected_uuid}); refusing full destroy to protect foreign data. Run `studiofs destroy {name} --local` to remove only local state"
    )]
    ForeignVolumeMarker {
        name: String,
        expected_uuid: String,
        owner_uuid: String,
        owner_backend: String,
    },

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

A Redis-backed volume shows the S3 binding stored in Redis and its UUID-scoped \
data prefix (<name>/<uuid>/) before confirmation, then is fenced against new \
writers and verified against that binding before any S3 object is deleted; a \
live client session refuses. Only that UUID-scoped prefix is deleted, so a \
replacement volume with the same name is never touched. Rerunning an \
interrupted destroy resumes it.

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
            RedisTarget::Present(payload) => {
                println!(
                    "  1. {}",
                    describe_payload_scope(payload.target.format(), &payload.root)
                );
            }
            RedisTarget::Gone => println!(
                "  1. Nothing remote: the Redis volume is already gone (an earlier destroy finished)."
            ),
            RedisTarget::NotRedis => {
                let prefix = DataStoreConfig::from(format_info).data_prefix;
                println!("  1. {}", describe_payload_scope(format_info, &prefix));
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
    Present(Box<RedisPayload>),
    /// An earlier destroy already finished remotely; only local cleanup is left.
    Gone,
}

/// Everything a Redis full destroy needs to delete the payload, prepared from
/// the confirmed format before the fence, so nothing that can still fail
/// (S3 settings, the prefix check) runs after the volume is fenced.
struct RedisPayload {
    target: DestroyTarget,
    store: DataStore,
    /// The volume's UUID-scoped root, `<name>/<uuid>/`: the only prefix deleted.
    root: String,
}

/// Validates the UUID-scoped data prefix and builds the data store from the
/// confirmed format. Writes nothing anywhere.
fn prepare_redis_payload(target: DestroyTarget) -> DestroyResult<RedisPayload> {
    let config = DataStoreConfig::from(target.format());
    let root = config
        .uuid_scoped_root()
        .ok_or_else(|| DestroyError::RedisPrefixNotUuidScoped {
            prefix: config.data_prefix.clone(),
        })?;
    let store = DataStore::new(&config)?;
    Ok(RedisPayload {
        target,
        store,
        root,
    })
}

/// What a full destroy deletes from S3. Never prints credentials; an endpoint
/// carrying userinfo, a query or a fragment is hidden.
fn describe_payload_scope(format: &studiofs_meta::FormatInfo, prefix: &str) -> String {
    let endpoint = if format.endpoint.contains(['@', '?', '#']) {
        "<redacted>"
    } else {
        format.endpoint.as_str()
    };
    format!(
        "All data in S3 bucket '{}' at endpoint '{endpoint}' with prefix '{prefix}'",
        format.bucket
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
    let payload = prepare_redis_payload(target)?;
    check_foreign_marker_readonly(&payload.store, payload.target.format()).await?;
    Ok(RedisTarget::Present(Box::new(payload)))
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

async fn check_foreign_marker_readonly(
    store: &DataStore,
    format_info: &studiofs_meta::FormatInfo,
) -> DestroyResult<()> {
    if let Some(existing) = store.read_volume_marker().await?
        && existing.uuid != format_info.uuid
    {
        return Err(DestroyError::ForeignVolumeMarker {
            name: format_info.name.clone(),
            expected_uuid: format_info.uuid.clone(),
            owner_uuid: existing.uuid,
            owner_backend: existing.backend.to_string(),
        });
    }
    Ok(())
}

async fn verify_or_claim_destroy_marker(
    store: &DataStore,
    format_info: &studiofs_meta::FormatInfo,
    backend: VolumeMarkerBackend,
) -> DestroyResult<()> {
    match store.ensure_volume_marker(backend).await? {
        VolumeMarkerClaim::Claimed(_) | VolumeMarkerClaim::AlreadyOurs(_) => Ok(()),
        VolumeMarkerClaim::Foreign(existing) => Err(DestroyError::ForeignVolumeMarker {
            name: format_info.name.clone(),
            expected_uuid: format_info.uuid.clone(),
            owner_uuid: existing.uuid,
            owner_backend: existing.backend.to_string(),
        }),
    }
}

async fn delete_pg_volume_payload_and_marker(
    store: &DataStore,
    format_info: &studiofs_meta::FormatInfo,
) -> DestroyResult<()> {
    verify_or_claim_destroy_marker(store, format_info, VolumeMarkerBackend::Postgres).await?;
    store.delete_volume_data().await?;
    store.delete_volume_marker().await?;
    Ok(())
}

async fn delete_redis_volume_payload_and_marker(
    store: &DataStore,
    format_info: &studiofs_meta::FormatInfo,
) -> DestroyResult<String> {
    verify_or_claim_destroy_marker(store, format_info, VolumeMarkerBackend::Redis).await?;
    let root = store.delete_uuid_scoped_volume_data().await?;
    store.delete_volume_marker().await?;
    Ok(root)
}

async fn delete_volume_data(format_info: &studiofs_meta::FormatInfo) -> DestroyResult<()> {
    let ds = DataStore::new(&DataStoreConfig::from(format_info))?;
    delete_pg_volume_payload_and_marker(&ds, format_info).await?;
    println!("✓ S3 data deleted.");
    Ok(())
}

async fn delete_remote_state(
    format_info: &studiofs_meta::FormatInfo,
    redis_target: &RedisTarget,
) -> DestroyResult<()> {
    if let Some(redis) = &format_info.metadata.redis {
        return match redis_target {
            RedisTarget::Present(payload) => delete_redis_volume(payload, redis).await,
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

/// Fences the Redis volume (verifying that its stored format is still the
/// confirmed one and refusing a live session) before any S3 object is deleted,
/// deletes only the volume's UUID-scoped payload root, then deletes its
/// metadata keys. Every step repeats safely, so rerunning an interrupted
/// destroy resumes it.
async fn delete_redis_volume(
    payload: &RedisPayload,
    redis: &studiofs_meta::schema::RedisConfig,
) -> DestroyResult<()> {
    let mut admin = studiofs_meta::open_redis_volume_admin(redis)
        .await
        .map_err(DestroyError::PostgresConnection)?;
    let result = async {
        println!("Fencing Redis metadata against new writers...");
        let start = admin
            .begin_volume_destroy(redis.volume_id, &payload.target)
            .await
            .map_err(DestroyError::Postgres)?;
        match start {
            VolumeDestroyStart::OwnsPayload => {
                let root =
                    delete_redis_volume_payload_and_marker(&payload.store, payload.target.format())
                        .await?;
                println!("✓ S3 data under '{root}' deleted.");
            }
            // The registry no longer names this volume: an earlier run released
            // it after deleting the S3 data.
            VolumeDestroyStart::PayloadNotOwned => {
                println!("S3 prefix is not owned by this volume any more; skipped.");
            }
            VolumeDestroyStart::RemoteGone => {
                println!("The remote Redis volume is already gone; nothing remote to delete.");
                return Ok(());
            }
        }
        println!("Deleting Redis metadata...");
        match admin.delete_volume(redis.volume_id).await {
            Ok(_) => println!("✓ Redis metadata deleted."),
            // A concurrent destroy of the same UUID finished the unlink first;
            // NotFormatted is returned only once that is verified.
            Err(MetaError::NotFormatted) => {
                println!("✓ Redis metadata was already deleted by a concurrent destroy.");
            }
            Err(error) => return Err(DestroyError::Postgres(error)),
        }
        Ok(())
    }
    .await;
    let closed = close_redis_admin(admin).await;
    result.and(closed)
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

    fn target_of(format: &studiofs_meta::FormatInfo) -> DestroyTarget {
        DestroyTarget::from_stored(serde_json::to_vec(format).unwrap()).unwrap()
    }

    #[test]
    fn destroy_confirmation_shows_the_shared_binding_and_uuid_root_without_credentials() {
        let local = sample_format("local-bucket", "https://local.example");
        let mut shared = sample_format("shared-bucket", "https://shared.example");
        shared.data_prefix = "vol/uuid/objects/".to_owned();
        let payload = prepare_redis_payload(target_of(&shared)).unwrap();

        let shown = describe_payload_scope(payload.target.format(), &payload.root);

        assert_eq!(
            shown,
            "All data in S3 bucket 'shared-bucket' at endpoint 'https://shared.example' with prefix 'vol/uuid/'"
        );
        assert!(!shown.contains(&local.bucket), "{shown}");
        let hidden =
            describe_payload_scope(&sample_format("b", "https://key:pw@s3.example"), "vol/");
        assert!(
            !hidden.contains("pw") && !hidden.contains("shown-"),
            "{hidden}"
        );
    }

    #[test]
    fn redis_destroy_refuses_a_name_scoped_prefix_before_any_write() {
        // Nothing here talks to Redis: the refusal comes before the fence.
        for prefix in ["vol/objects/", "", "vol/other-uuid/objects/"] {
            let mut format = sample_format("b", "https://s3.example");
            format.data_prefix = prefix.to_owned();
            let error = prepare_redis_payload(target_of(&format))
                .err()
                .expect("a non-UUID-scoped prefix must refuse");
            assert!(
                matches!(&error, DestroyError::RedisPrefixNotUuidScoped { .. }),
                "{error}"
            );
            let rendered = error.to_string();
            assert!(rendered.contains("--local"), "{rendered}");
            assert!(!rendered.contains("shown-secret-key"), "{rendered}");
        }
    }

    #[test]
    fn redis_destroy_refuses_invalid_s3_settings_before_the_fence() {
        let mut format = sample_format("b", "not a valid endpoint://");
        format.data_prefix = "vol/uuid/objects/".to_owned();
        let error = prepare_redis_payload(target_of(&format))
            .err()
            .expect("invalid S3 settings must refuse before the fence");
        assert!(matches!(error, DestroyError::DataStore(_)), "{error}");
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

    #[tokio::test]
    async fn pg_destroy_refuses_foreign_marker_and_preserves_objects() {
        let raw = opendal::Operator::new(opendal::services::Memory::default()).unwrap();
        let mut pg_format = sample_format("shared-bucket", "https://s3.example");
        pg_format.uuid = "pg-uuid".into();
        pg_format.data_prefix = "vol/objects/".into();

        let mut redis_format = sample_format("shared-bucket", "https://s3.example");
        redis_format.uuid = "redis-uuid".into();
        redis_format.data_prefix = "vol/redis-uuid/objects/".into();

        let redis_store =
            DataStore::with_operator_for_test(&DataStoreConfig::from(&redis_format), raw.clone())
                .unwrap();
        redis_store
            .claim_volume_marker(VolumeMarkerBackend::Redis)
            .await
            .unwrap();
        raw.write("vol/objects/aa/bb/pg-payload", "pg")
            .await
            .unwrap();
        raw.write("vol/redis-uuid/objects/aa/bb/redis-payload", "redis")
            .await
            .unwrap();

        let pg_store =
            DataStore::with_operator_for_test(&DataStoreConfig::from(&pg_format), raw.clone())
                .unwrap();
        let err = delete_pg_volume_payload_and_marker(&pg_store, &pg_format)
            .await
            .expect_err("PG destroy must refuse foreign marker");
        assert!(
            matches!(err, DestroyError::ForeignVolumeMarker { .. }),
            "{err}"
        );
        assert!(raw.exists("vol/objects/aa/bb/pg-payload").await.unwrap());
        assert!(
            raw.exists("vol/redis-uuid/objects/aa/bb/redis-payload")
                .await
                .unwrap()
        );
        assert!(raw.exists("vol/.studiofs-volume").await.unwrap());
    }

    #[tokio::test]
    async fn pg_destroy_claims_legacy_deletes_payload_preserves_redis_root_and_removes_marker() {
        let raw = opendal::Operator::new(opendal::services::Memory::default()).unwrap();
        let mut pg_format = sample_format("shared-bucket", "https://s3.example");
        pg_format.uuid = "pg-uuid".into();
        pg_format.data_prefix = "vol/objects/".into();

        raw.write("vol/objects/aa/bb/pg-payload", "pg")
            .await
            .unwrap();
        raw.write("vol/redis-uuid/objects/aa/bb/redis-payload", "redis")
            .await
            .unwrap();

        let pg_store =
            DataStore::with_operator_for_test(&DataStoreConfig::from(&pg_format), raw.clone())
                .unwrap();
        delete_pg_volume_payload_and_marker(&pg_store, &pg_format)
            .await
            .expect(
                "legacy PG destroy without marker should claim, delete payload, then delete marker",
            );

        assert!(!raw.exists("vol/objects/aa/bb/pg-payload").await.unwrap());
        assert!(!raw.exists("vol/.studiofs-volume").await.unwrap());
        assert!(
            raw.exists("vol/redis-uuid/objects/aa/bb/redis-payload")
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn redis_destroy_refuses_foreign_marker_and_deletes_scoped_root_then_marker() {
        let raw = opendal::Operator::new(opendal::services::Memory::default()).unwrap();
        let mut redis_format = sample_format("shared-bucket", "https://s3.example");
        redis_format.uuid = "redis-uuid".into();
        redis_format.data_prefix = "vol/redis-uuid/objects/".into();

        let mut pg_format = sample_format("shared-bucket", "https://s3.example");
        pg_format.uuid = "pg-uuid".into();
        pg_format.data_prefix = "vol/objects/".into();

        let pg_store =
            DataStore::with_operator_for_test(&DataStoreConfig::from(&pg_format), raw.clone())
                .unwrap();
        pg_store
            .claim_volume_marker(VolumeMarkerBackend::Postgres)
            .await
            .unwrap();
        raw.write("vol/redis-uuid/objects/aa/bb/redis-payload", "redis")
            .await
            .unwrap();
        raw.write("vol/objects/aa/bb/pg-payload", "pg")
            .await
            .unwrap();

        let redis_store =
            DataStore::with_operator_for_test(&DataStoreConfig::from(&redis_format), raw.clone())
                .unwrap();
        assert!(matches!(
            check_foreign_marker_readonly(&redis_store, &redis_format).await,
            Err(DestroyError::ForeignVolumeMarker { .. })
        ));
        assert!(matches!(
            delete_redis_volume_payload_and_marker(&redis_store, &redis_format).await,
            Err(DestroyError::ForeignVolumeMarker { .. })
        ));
        assert!(
            raw.exists("vol/redis-uuid/objects/aa/bb/redis-payload")
                .await
                .unwrap()
        );

        // Once the marker belongs to Redis, destroy deletes only its UUID root and the marker.
        pg_store.delete_volume_marker().await.unwrap();
        redis_store
            .claim_volume_marker(VolumeMarkerBackend::Redis)
            .await
            .unwrap();
        let root = delete_redis_volume_payload_and_marker(&redis_store, &redis_format)
            .await
            .expect("owned Redis destroy should succeed");
        assert_eq!(root, "vol/redis-uuid/");
        assert!(
            !raw.exists("vol/redis-uuid/objects/aa/bb/redis-payload")
                .await
                .unwrap()
        );
        assert!(!raw.exists("vol/.studiofs-volume").await.unwrap());
        assert!(raw.exists("vol/objects/aa/bb/pg-payload").await.unwrap());
    }
}
