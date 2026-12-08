//! `studiofs destroy` — permanently delete a volume.

use crate::cli::cache_layout::describe_cache_layout_state;
use clap::Args;
use std::io::{self, Write};
use std::path::Path;
use studiofs_cache::runtime::{LocalPayloadRuntimeDetection, detect_cache_backends};
use studiofs_data::{DataStore, DataStoreConfig, store::DataError};
use studiofs_meta::engine::MetaError;
use studiofs_meta::shared_metadata::admin::VolumeDestroyStart;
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

A Redis-backed volume is fenced against new writers and verified by UUID before \
any S3 object is deleted; a live client session refuses the destroy. Rerunning \
an interrupted destroy resumes it.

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
            // volume an interrupted destroy already fenced. Its identity is verified
            // by the destroy fence, after confirmation and before any deletion.
            if let Ok(info) = studiofs_meta::RedbMetaEngine::read_format_info_readonly(&db_path)
                && info.metadata.backend == studiofs_meta::MetadataBackend::RedisCompatible
            {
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
        println!(
            "  1. All data in S3 bucket '{}' with prefix '{}/'",
            format_info.bucket, name
        );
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
        match crate::runtime_bridge::block_on(delete_remote_state(format_info)) {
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

async fn delete_remote_state(format_info: &studiofs_meta::FormatInfo) -> DestroyResult<()> {
    if let Some(redis) = &format_info.metadata.redis {
        return delete_redis_volume(format_info, redis).await;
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

/// Fences the Redis volume (verifying its UUID and refusing a live session)
/// before any S3 object is deleted, then deletes its metadata keys. Every step
/// repeats safely, so rerunning an interrupted destroy resumes it.
async fn delete_redis_volume(
    format_info: &studiofs_meta::FormatInfo,
    redis: &studiofs_meta::schema::RedisConfig,
) -> DestroyResult<()> {
    let mut admin = studiofs_meta::open_redis_volume_admin(redis)
        .await
        .map_err(DestroyError::PostgresConnection)?;
    let result = async {
        println!("Fencing Redis metadata against new writers...");
        let start = admin
            .begin_volume_destroy(redis.volume_id, &format_info.uuid)
            .await
            .map_err(DestroyError::Postgres)?;
        match start {
            // `studiofs umeta` updates S3 settings only in the shared format, so
            // the payload is deleted under the stored copy, never the local one.
            VolumeDestroyStart::OwnsPayload(shared) => {
                if shared.name != format_info.name {
                    return Err(DestroyError::Postgres(MetaError::Storage(format!(
                        "shared format names volume {:?}, not {:?}; refusing to delete",
                        shared.name, format_info.name
                    ))));
                }
                delete_volume_data(&shared).await?;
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
    let closed = tokio::time::timeout(std::time::Duration::from_secs(30), admin.close())
        .await
        .map_err(|_| MetaError::Timeout("close redis connection timed out after 30s".to_owned()))
        .and_then(|result| result)
        .map_err(DestroyError::Postgres);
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
