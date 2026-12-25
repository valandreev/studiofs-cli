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
use studiofs_meta::shared_metadata::admin::{
    DestroyTarget, SharedMetadataAdminBackend, VolumeDestroyStart,
};
use studiofs_meta::{MetaError, MetaResult, MetadataBackend, redb_engine::LocalCleanupOwner};
use thiserror::Error;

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

    /// Only the canonical payload prefix is covered by full destroy.
    #[error(
        "the volume's S3 data prefix does not match its canonical prefix {expected:?}; refusing a full destroy. Run `studiofs destroy --local` and remove its objects from the bucket manually"
    )]
    PrefixNotCanonical { expected: String },

    #[error("volume identity changed since confirmation; rerun destroy")]
    IdentityChanged,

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

Every backend stores data under <name>/objects/ and deletes only that prefix, \
after verifying the bucket ownership marker <name>/.studiofs-volume, which it \
removes last. A Redis-backed volume shows the S3 binding stored in Redis before \
confirmation, then is fenced against new writers and verified against that \
binding before any S3 object is deleted; a live client session refuses. \
Rerunning an interrupted destroy resumes it.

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

fn managed_directory(meta_dir: &Path, db_path: &Path) -> DestroyResult<same_file::Handle> {
    let directory = meta_dir.symlink_metadata()?;
    if !directory.is_dir() {
        return Err(DestroyError::IdentityChanged);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        if directory.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(DestroyError::IdentityChanged);
        }
    }
    match db_path.symlink_metadata() {
        Ok(file) if !file.is_file() => return Err(DestroyError::IdentityChanged),
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error.into()),
        _ => {}
    }
    Ok(same_file::Handle::from_path(meta_dir)?)
}

fn acquire_local_owner(
    db_path: &Path,
    name: &str,
    confirmed: Option<&studiofs_meta::FormatInfo>,
) -> DestroyResult<LocalCleanupOwner> {
    let owner = LocalCleanupOwner::open(db_path, confirmed.is_none()).inspect_err(|_| {
        eprintln!(
            "Failed to open the local metadata database for exclusive use (see the error below). If another local process is using this database, unmount the volume or close that process before retrying."
        );
    })?;
    // With no confirmed header, only local cleanup is permitted. Exclusive
    // ownership is still required, even for a database interrupted during init.
    let current = match owner.get_format_info() {
        Err(_) if confirmed.is_none() => return Ok(owner),
        result => result?,
    };
    if let Some(previous) = confirmed {
        super::utils::validate_local_volume(name, &current)?;
        if previous.uuid != current.uuid
            || previous.metadata.backend != current.metadata.backend
            || previous.metadata.shared_volume_id() != current.metadata.shared_volume_id()
            || previous.metadata.shared_metadata_url() != current.metadata.shared_metadata_url()
            || previous.metadata.redis.as_ref().map(|r| &r.key_prefix)
                != current.metadata.redis.as_ref().map(|r| &r.key_prefix)
            || previous.endpoint != current.endpoint
            || previous.region != current.region
            || previous.bucket != current.bucket
            || previous.data_prefix != current.data_prefix
        {
            return Err(DestroyError::IdentityChanged);
        }
    } else if current.name != name
        && super::utils::validate_local_volume(&current.name, &current).is_ok()
    {
        return Err(DestroyError::IdentityChanged);
    }
    Ok(owner)
}

pub fn run(name: &str, meta_dir: &Path, mode: DestroyMode) -> DestroyResult<()> {
    super::utils::validate_volume_name(name).map_err(|_| DestroyError::IdentityChanged)?;
    let db_path = meta_dir.join(format!("{name}.db"));
    if !db_path.try_exists()? && (mode.should_remove_remote() || !meta_dir.is_dir()) {
        return Err(DestroyError::MetadataMissing {
            path: db_path.display().to_string(),
        });
    }

    let directory = managed_directory(meta_dir, &db_path)?;
    let header = studiofs_meta::RedbMetaEngine::read_format_info_readonly(&db_path);
    let (format_info, target) = match mode {
        DestroyMode::LocalOnly => {
            // A damaged header must never select a cache or a remote target.
            let verified = header
                .ok()
                .filter(|info| super::utils::validate_local_volume(name, info).is_ok());
            (verified, None)
        }
        DestroyMode::Full => {
            let info = header?;
            super::utils::validate_local_volume(name, &info)?;
            let target = match crate::runtime_bridge::block_on(read_destroy_target(&info)) {
                Err(DestroyError::Postgres(MetaError::UuidMismatch { local, remote })) => {
                    print_uuid_mismatch_advice(name, &local, &remote);
                    return Ok(());
                }
                result => result?,
            };
            (Some(info), target)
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
        println!("This will permanently delete:");
        if let Some(payload) = &target {
            println!(
                "  1. {}",
                describe_payload_scope(payload.target.format(), &payload.prefix)
            );
        } else {
            println!(
                "  1. Nothing remote: the Redis volume is already gone (an earlier destroy finished)."
            );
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
    // Defer writable open and any redb repair until confirmation, then retain
    // the same-database mount exclusion through remote cleanup.
    if directory != managed_directory(meta_dir, &db_path)? {
        return Err(DestroyError::IdentityChanged);
    }
    let local_meta_owner = acquire_local_owner(&db_path, name, format_info.as_ref())?;

    if let Some(payload) = target {
        let info = format_info.as_ref().ok_or(MetaError::NotFormatted)?;
        println!("Deleting data from S3 and metadata backends...");
        match crate::runtime_bridge::block_on(delete_remote_state(info, &payload)) {
            Err(DestroyError::Postgres(MetaError::UuidMismatch { local, remote })) => {
                print_uuid_mismatch_advice(name, &local, &remote);
                return Ok(());
            }
            result => result?,
        }
        println!("✓ Remote metadata and data deleted.");
    }

    // 5. Delete metadata directory
    println!("Deleting local metadata files...");
    if directory != managed_directory(meta_dir, &db_path)? {
        return Err(DestroyError::IdentityChanged);
    }
    drop(local_meta_owner);
    drop(directory);
    std::fs::remove_dir_all(meta_dir)?;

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

/// Prepared only from the storage binding shown for confirmation.
struct DestroyPayload {
    target: DestroyTarget,
    store: DataStore,
    prefix: String,
}

fn verify_payload_prefix(name: &str, prefix: &str) -> DestroyResult<()> {
    let expected = studiofs_data::canonical_data_prefix(name);
    if prefix != expected {
        return Err(DestroyError::PrefixNotCanonical { expected });
    }
    Ok(())
}

/// Checks that the data prefix is the canonical one and builds the data store
/// from the confirmed format. Writes nothing anywhere.
fn prepare_payload(target: DestroyTarget) -> DestroyResult<DestroyPayload> {
    let config = DataStoreConfig::from(target.format());
    verify_payload_prefix(&config.volume_name, &config.data_prefix)?;
    let store = DataStore::new(&config)?;
    Ok(DestroyPayload {
        target,
        store,
        prefix: config.data_prefix,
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

const ADMIN_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug)]
enum DestroyAdminStep {
    Connect,
    Lookup,
    Lock,
    Delete,
}

impl DestroyAdminStep {
    async fn run<T>(
        self,
        backend: MetadataBackend,
        limit: Duration,
        request: impl Future<Output = MetaResult<T>>,
    ) -> MetaResult<T> {
        // Redis already bounds individual requests during its multi-batch cleanup.
        if backend != MetadataBackend::Postgres {
            return request.await;
        }
        let operation = match self {
            Self::Connect => "connection",
            Self::Lookup => "destroy target lookup",
            Self::Lock => "destroy target lock",
            Self::Delete => "metadata deletion",
        };
        let result = tokio::time::timeout(limit, request)
            .await
            .unwrap_or_else(|_| {
                Err(MetaError::Timeout(format!(
                    "PostgreSQL {operation} timed out"
                )))
            });
        // COMMIT may have reached the server even if we lost its reply.
        // Keep the local copy and never automatically repeat the deletion.
        const UNKNOWN: &str =
            "Deletion outcome is unknown. Verify the remote volume before retrying.";
        match (self, result) {
            (Self::Delete, Err(MetaError::Timeout(detail))) => {
                Err(MetaError::Timeout(format!("{detail}. {UNKNOWN}")))
            }
            (Self::Delete, Err(MetaError::RemoteUnavailable(detail))) => {
                Err(MetaError::RemoteUnavailable(format!("{detail}. {UNKNOWN}")))
            }
            (_, result) => result,
        }
    }
}

async fn open_destroy_admin(
    info: &studiofs_meta::FormatInfo,
) -> DestroyResult<Box<dyn SharedMetadataAdminBackend>> {
    use studiofs_meta::schema::is_redis_meta_url;
    let metadata = &info.metadata;
    match (metadata.backend, &metadata.postgres, &metadata.redis) {
        (MetadataBackend::Postgres, Some(pg), None)
            if pg.volume_id > 0 && !pg.url.trim().is_empty() && !is_redis_meta_url(&pg.url) =>
        {
            DestroyAdminStep::Connect
                .run(
                    metadata.backend,
                    ADMIN_TIMEOUT,
                    studiofs_meta::open_shared_metadata_admin(&pg.url),
                )
                .await
        }
        (MetadataBackend::RedisCompatible, None, Some(redis))
            if redis.volume_id > 0 && is_redis_meta_url(&redis.url) =>
        {
            studiofs_meta::open_redis_volume_admin(redis).await
        }
        _ => return Err(DestroyError::IdentityChanged),
    }
    .map_err(DestroyError::PostgresConnection)
}

async fn read_destroy_target(
    info: &studiofs_meta::FormatInfo,
) -> DestroyResult<Option<DestroyPayload>> {
    let id = info
        .metadata
        .shared_volume_id()
        .ok_or(DestroyError::IdentityChanged)?;
    let mut admin = open_destroy_admin(info).await?;
    let read = DestroyAdminStep::Lookup
        .run(
            info.metadata.backend,
            ADMIN_TIMEOUT,
            admin.read_volume_destroy_target(id, &info.uuid),
        )
        .await
        .map_err(DestroyError::Postgres);
    let target = match finish_destroy_admin(admin, read).await? {
        Some(target) => target,
        None if info.metadata.backend == MetadataBackend::Postgres => {
            DestroyTarget::unpublished_postgres(info.clone())
        }
        None => return Ok(None),
    };
    let shared = target.format();
    if shared.name != info.name
        || shared.uuid != info.uuid
        || shared.metadata.backend != info.metadata.backend
        || shared.metadata.shared_volume_id() != Some(id)
    {
        return Err(DestroyError::IdentityChanged);
    }
    let payload = prepare_payload(target)?;
    check_foreign_marker_readonly(&payload.store, payload.target.format()).await?;
    Ok(Some(payload))
}

async fn finish_destroy_admin<T>(
    admin: Box<dyn SharedMetadataAdminBackend>,
    result: DestroyResult<T>,
) -> DestroyResult<T> {
    // A dropped query future can still have a pending request on the connection.
    // Stop and join the dedicated driver instead of waiting on that request.
    if result.is_err() {
        let _ = tokio::time::timeout(ADMIN_TIMEOUT, admin.abort()).await;
        return result;
    }
    tokio::time::timeout(ADMIN_TIMEOUT, admin.close())
        .await
        .map_err(|_| MetaError::Timeout("close metadata connection timed out after 30s".to_owned()))
        .and_then(|result| result)
        .map_err(DestroyError::Postgres)?;
    result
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
    verify_payload_prefix(&format_info.name, store.data_prefix())?;
    if store.volume_uuid() != format_info.uuid {
        return Err(DestroyError::IdentityChanged);
    }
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

/// Deletes a volume's S3 data the same way for every metadata backend: verify
/// or claim `<name>/.studiofs-volume`, delete the data prefix, then the marker.
///
/// The marker is matched by name and UUID, so a volume loaded from a PostgreSQL
/// dump into Redis keeps owning its PostgreSQL-era marker. An absent marker is
/// claimed, on every backend: volumes from before the
/// marker have none, and the conditional create either proves no other volume
/// owns `<name>/` or reports that owner as foreign before anything is deleted.
async fn delete_volume_payload_and_marker(
    store: &DataStore,
    format_info: &studiofs_meta::FormatInfo,
    backend: VolumeMarkerBackend,
) -> DestroyResult<()> {
    verify_or_claim_destroy_marker(store, format_info, backend).await?;
    store.delete_volume_data().await?;
    store.delete_volume_marker().await?;
    Ok(())
}

/// Keep the same admin session from target verification through metadata deletion.
async fn delete_remote_state(
    info: &studiofs_meta::FormatInfo,
    payload: &DestroyPayload,
) -> DestroyResult<()> {
    let id = info
        .metadata
        .shared_volume_id()
        .ok_or(DestroyError::IdentityChanged)?;
    let mut admin = open_destroy_admin(info).await?;
    let result = async {
        let start = DestroyAdminStep::Lock
            .run(
                info.metadata.backend,
                ADMIN_TIMEOUT,
                admin.begin_volume_destroy(id, &payload.target),
            )
            .await
            .map_err(DestroyError::Postgres)?;
        match start {
            VolumeDestroyStart::OwnsPayload => {
                delete_volume_payload_and_marker(
                    &payload.store,
                    payload.target.format(),
                    VolumeMarkerBackend::from(info.metadata.backend),
                )
                .await?;
                println!("✓ S3 data under '{}' deleted.", payload.prefix);
            }
            VolumeDestroyStart::PayloadNotOwned => {
                println!("S3 prefix is not owned by this volume any more; skipped.");
            }
            VolumeDestroyStart::RemoteGone => return Ok(()),
        }
        match DestroyAdminStep::Delete
            .run(
                info.metadata.backend,
                ADMIN_TIMEOUT,
                admin.delete_volume(id),
            )
            .await
        {
            Ok(1) => Ok(()),
            Ok(_) => Err(DestroyError::IdentityChanged),
            Err(MetaError::NotFormatted)
                if info.metadata.backend == MetadataBackend::RedisCompatible =>
            {
                Ok(())
            }
            Err(error) => Err(DestroyError::Postgres(error)),
        }
    }
    .await;
    finish_destroy_admin(admin, result).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use studiofs_cache::runtime::LocalPayloadLayout;
    use studiofs_meta::MetaFormat;

    #[tokio::test]
    async fn destroy_postgres_admin_steps_stop_at_their_deadline() {
        use DestroyAdminStep::{Connect, Delete, Lock, Lookup};
        for step in [Lookup, Connect, Lock, Delete] {
            let call = step.run(
                MetadataBackend::Postgres,
                Duration::ZERO,
                std::future::pending::<MetaResult<()>>(),
            );
            let result = tokio::time::timeout(Duration::from_secs(1), call).await;
            let Ok(Err(MetaError::Timeout(detail))) = result else {
                panic!("{step:?} did not report its own deadline");
            };
            assert_eq!(
                detail.contains("outcome is unknown"),
                matches!(step, Delete)
            );
        }
    }

    #[tokio::test]
    async fn destroy_postgres_delete_reports_an_unconfirmed_commit() {
        let result = DestroyAdminStep::Delete
            .run(MetadataBackend::Postgres, ADMIN_TIMEOUT, async {
                Err::<u64, _>(MetaError::RemoteUnavailable("connection closed".into()))
            })
            .await;
        assert!(
            matches!(result, Err(MetaError::RemoteUnavailable(detail)) if detail.contains("outcome is unknown"))
        );
    }

    #[tokio::test]
    async fn destroy_admin_preserves_completed_results() {
        for backend in [MetadataBackend::Postgres, MetadataBackend::RedisCompatible] {
            let delete = |result: MetaResult<u64>| {
                DestroyAdminStep::Delete.run(backend, ADMIN_TIMEOUT, std::future::ready(result))
            };
            assert_eq!(delete(Ok(1)).await.unwrap(), 1);
            assert_eq!(delete(Ok(0)).await.unwrap(), 0);
            assert!(matches!(
                delete(Err(MetaError::NotFormatted)).await,
                Err(MetaError::NotFormatted)
            ));
        }
    }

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
    fn local_recovery_can_own_an_unformatted_database_without_a_remote_target() {
        let tmp = studiofs_test_support::workspace_target_tempdir("owner-");
        let path = tmp.path().join("vol.db");
        let owner = acquire_local_owner(&path, "vol", None).unwrap();
        assert!(matches!(
            owner.get_format_info(),
            Err(MetaError::NotFormatted)
        ));
        drop(owner);
        assert!(acquire_local_owner(&path, "vol", Some(&volume("uuid"))).is_err());
    }

    #[test]
    fn destroy_rechecks_confirmed_local_identity_under_exclusive_ownership() {
        use studiofs_meta::RedbMetaEngine;

        let tmp = studiofs_test_support::workspace_target_tempdir("owner-");
        let path = tmp.path().join("vol.db");
        let current = volume("de305d54-75b4-431b-adb2-eb6b9e546014");
        let confirmed = volume("11111111-2222-4333-8444-555555555555");
        let db = RedbMetaEngine::open(&path).unwrap();
        db.set_format_info(&current).unwrap();
        drop(db);

        assert!(acquire_local_owner(&path, "vol", Some(&confirmed)).is_err());
        let mut changed = current.clone();
        changed.bucket = "archive".into();
        assert!(acquire_local_owner(&path, "vol", Some(&changed)).is_err());
        assert!(acquire_local_owner(&path, "archive", None).is_err());
        let owner = acquire_local_owner(&path, "vol", Some(&current)).unwrap();
        assert_eq!(owner.get_format_info().unwrap().uuid, current.uuid);
        drop(owner);
        // Local recovery can first learn the header after the exclusive open.
        assert!(acquire_local_owner(&path, "vol", None).is_ok());
    }

    #[test]
    fn destroy_confirmation_shows_the_shared_binding_and_canonical_prefix_without_credentials() {
        let local = sample_format("local-bucket", "https://local.example");
        let mut shared = sample_format("shared-bucket", "https://shared.example");
        shared.data_prefix = "vol/objects/".to_owned();
        let payload = prepare_payload(target_of(&shared)).unwrap();

        let shown = describe_payload_scope(payload.target.format(), &payload.prefix);

        assert_eq!(
            shown,
            "All data in S3 bucket 'shared-bucket' at endpoint 'https://shared.example' with prefix 'vol/objects/'"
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
    fn redis_destroy_refuses_a_non_canonical_prefix_before_any_write() {
        // Nothing here talks to Redis or S3: the refusal comes before the fence.
        for prefix in [
            "vol/uuid/objects/",
            "vol/objects/sub/",
            "vol/",
            "other/objects/",
            "shared/",
            "/",
        ] {
            let mut format = sample_format("b", "https://s3.example");
            format.data_prefix = prefix.to_owned();
            let error = prepare_payload(target_of(&format))
                .err()
                .expect("a non-canonical prefix must refuse");
            assert!(
                matches!(&error, DestroyError::PrefixNotCanonical { .. }),
                "{prefix:?}: {error}"
            );
            let rendered = error.to_string();
            assert!(rendered.contains("--local"), "{rendered}");
            assert!(rendered.contains("vol/objects/"), "{rendered}");
            assert!(!rendered.contains("shown-secret-key"), "{rendered}");
        }
        // An empty stored prefix normalizes to the canonical one, as on PostgreSQL.
        for prefix in ["vol/objects/", "vol/objects", ""] {
            let mut format = sample_format("b", "https://s3.example");
            format.data_prefix = prefix.to_owned();
            let payload = prepare_payload(target_of(&format)).unwrap();
            assert_eq!(payload.prefix, "vol/objects/", "{prefix:?}");
        }
    }

    #[test]
    fn redis_destroy_refuses_invalid_s3_settings_before_the_fence() {
        let mut format = sample_format("b", "not a valid endpoint://");
        format.data_prefix = "vol/objects/".to_owned();
        let error = prepare_payload(target_of(&format))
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

    const OWNED: [&str; 2] = [
        "vol/objects/aa/bb/payload",
        "vol/objects/metadata/snapshots/snap-1/metadata.redb",
    ];
    /// Same-name-prefix neighbours and another volume's marker: never deleted.
    const NEIGHBOURS: [&str; 4] = [
        "volx/objects/y",
        "vol/objects2/z",
        "volx/.studiofs-volume",
        "other/.studiofs-volume",
    ];

    async fn seeded_bucket() -> opendal::Operator {
        let raw = opendal::Operator::new(opendal::services::Memory::default()).unwrap();
        for key in OWNED.into_iter().chain(NEIGHBOURS) {
            raw.write(key, "payload").await.unwrap();
        }
        raw
    }

    fn volume(uuid: &str) -> studiofs_meta::FormatInfo {
        let mut format = sample_format("shared-bucket", "https://s3.example");
        format.uuid = uuid.into();
        format.data_prefix = "vol/objects/".into();
        format
    }

    fn store_for(format: &studiofs_meta::FormatInfo, raw: &opendal::Operator) -> DataStore {
        DataStore::with_operator_for_test(&DataStoreConfig::from(format), raw.clone()).unwrap()
    }

    #[tokio::test]
    async fn destroy_checks_payload_ownership_before_claiming_a_marker() {
        let raw = opendal::Operator::new(opendal::services::Memory::default()).unwrap();
        let format = volume("11111111-2222-4333-8444-555555555555");
        let mut other_prefix = format.clone();
        other_prefix.data_prefix = studiofs_data::canonical_data_prefix("Archive");
        let other_volume = volume("de305d54-75b4-431b-adb2-eb6b9e546014");
        for stored in [other_prefix, other_volume] {
            let store = store_for(&stored, &raw);
            assert!(
                verify_or_claim_destroy_marker(&store, &format, VolumeMarkerBackend::Postgres)
                    .await
                    .is_err()
            );
            assert_eq!(store.read_volume_marker().await.unwrap(), None);
        }
    }

    async fn assert_neighbours_kept(raw: &opendal::Operator) {
        for key in NEIGHBOURS {
            assert!(raw.exists(key).await.unwrap(), "neighbour deleted: {key}");
        }
    }

    /// Every backend deletes `<name>/objects/` and then its marker, whichever
    /// backend wrote the marker (a volume loaded from PostgreSQL into Redis
    /// keeps the PostgreSQL-era marker with the same UUID) or when it is absent.
    #[tokio::test]
    async fn destroy_deletes_the_canonical_prefix_and_marker_on_every_backend() {
        let backends = [VolumeMarkerBackend::Postgres, VolumeMarkerBackend::Redis];
        for marker in [
            None,
            Some(VolumeMarkerBackend::Postgres),
            Some(VolumeMarkerBackend::Redis),
        ] {
            for backend in backends {
                let raw = seeded_bucket().await;
                let format = volume("11111111-2222-4333-8444-555555555555");
                let store = store_for(&format, &raw);
                if let Some(marker) = marker {
                    store.claim_volume_marker(marker).await.unwrap();
                }

                delete_volume_payload_and_marker(&store, &format, backend)
                    .await
                    .unwrap_or_else(|e| panic!("{marker:?} marker, {backend:?} destroy: {e}"));

                for key in OWNED {
                    assert!(!raw.exists(key).await.unwrap(), "volume key remains: {key}");
                }
                assert!(!raw.exists("vol/.studiofs-volume").await.unwrap());
                assert_neighbours_kept(&raw).await;
            }
        }
    }

    #[tokio::test]
    async fn destroy_refuses_a_foreign_marker_before_any_deletion_on_every_backend() {
        for backend in [VolumeMarkerBackend::Postgres, VolumeMarkerBackend::Redis] {
            let raw = seeded_bucket().await;
            let foreign = volume("99999999-2222-4333-8444-555555555555");
            store_for(&foreign, &raw)
                .claim_volume_marker(VolumeMarkerBackend::Postgres)
                .await
                .unwrap();
            let ours = volume("11111111-2222-4333-8444-555555555555");
            let store = store_for(&ours, &raw);

            assert!(matches!(
                check_foreign_marker_readonly(&store, &ours).await,
                Err(DestroyError::ForeignVolumeMarker { .. })
            ));
            let error = delete_volume_payload_and_marker(&store, &ours, backend)
                .await
                .expect_err("a foreign marker must refuse");
            assert!(
                matches!(error, DestroyError::ForeignVolumeMarker { .. }),
                "{error}"
            );
            for key in OWNED {
                assert!(
                    raw.exists(key).await.unwrap(),
                    "deleted before refusal: {key}"
                );
            }
            assert_eq!(
                store.read_volume_marker().await.unwrap().unwrap().uuid,
                foreign.uuid
            );
            assert_neighbours_kept(&raw).await;
        }
    }
}
