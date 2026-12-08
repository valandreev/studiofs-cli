//! `studiofs init` — initialize a new filesystem volume.
//!
//! Bucket creation is automatic: if the target bucket does not exist the
//! command will attempt to create it (AWS SigV4 signed CreateBucket).
//! The command validates basic storage connectivity and metadata backend availability
//! before writing local metadata state.

use clap::Args;
use std::io::Write;
use std::path::{Path, PathBuf};
use studiofs_data::{
    DataStore, DataStoreConfig, DataStoreCryptoConfig, VolumeMarkerBackend, VolumeMarkerClaim,
    normalize_s3_endpoint_transport,
};
use studiofs_meta::{
    CURRENT_FORMAT_VERSION, DEFAULT_BLOCK_SIZE, ENCRYPTION_KEY_LENGTH, EncryptionConfig,
    FormatInfo, MetaFormat, MetaOpenOptions, RedbMetaEngine, open_meta_engine_with_options,
};
use tracing::{info, warn};
use uuid::Uuid;

#[cfg(test)]
use studiofs_meta::shared_metadata::lifecycle::crypto::VolumeCryptoKeyRecord;
use studiofs_meta::shared_metadata::lifecycle::crypto::validate_volume_crypto_provisioning;
#[cfg(test)]
use studiofs_meta::{MetadataBackend, MetadataConfig, PostgresConfig};

// ── Helpers ───────────────────────────────────────────────────────────────────

#[cfg(unix)]
fn get_current_ids() -> (u32, u32) {
    // SAFETY: these libc calls are read-only and safe for trusted process startup.
    unsafe { (libc::getuid(), libc::getgid()) }
}

#[cfg(windows)]
fn get_current_ids() -> (u32, u32) {
    (0, 0)
}

struct DeprecatedMetadataArgs {
    endpoint: Option<String>,
    bucket: Option<String>,
    access_key: Option<String>,
    secret_key: Option<String>,
    region: Option<String>,
}

impl DeprecatedMetadataArgs {
    fn is_present(&self) -> bool {
        self.endpoint.is_some()
            || self.bucket.is_some()
            || self.access_key.is_some()
            || self.secret_key.is_some()
            || self.region.is_some()
    }
}

struct InitRunRequest {
    name: String,
    object_store: DataStoreConfig,
    postgres_dsn: String,
    deprecated_metadata: DeprecatedMetadataArgs,
    meta_dir: PathBuf,
    trash_days: u32,
}

impl InitRunRequest {
    fn from_args(args: InitArgs) -> anyhow::Result<Self> {
        let meta_dir = super::utils::get_default_meta_dir(&args.name)?;
        let endpoint = normalize_s3_endpoint_transport(&args.endpoint)?;
        let region = if args.region.is_empty() {
            "us-east-1".to_string()
        } else {
            args.region
        };

        Ok(Self {
            name: args.name,
            object_store: DataStoreConfig {
                endpoint,
                bucket: args.bucket,
                access_key: args.access_key,
                secret_key: args.secret_key,
                region,
                volume_name: String::new(),
                data_prefix: String::new(),
                volume_uuid: "init-storage-probe".into(),
                crypto: DataStoreCryptoConfig::from(EncryptionConfig::new(
                    [0; ENCRYPTION_KEY_LENGTH],
                )),
                rotating_credentials: None,
            },
            postgres_dsn: args.meta,
            deprecated_metadata: DeprecatedMetadataArgs {
                endpoint: args.metadata_endpoint,
                bucket: args.metadata_bucket,
                access_key: args.metadata_access_key,
                secret_key: args.metadata_secret_key,
                region: args.metadata_region,
            },
            meta_dir,
            trash_days: args.trash_days,
        })
    }
}

#[derive(Args)]
#[command(about = "Initialize a new filesystem volume")]
#[command(long_about = "\
Initialize a new filesystem volume by validating S3 object storage, creating \
shared metadata state, and bootstrapping the local metadata cache \
for the current client.

Path layout is fixed by disk name (and UUID for a Redis-backed volume):
  • Data objects: <disk-name>/objects/... (PostgreSQL)
  • Data objects: <disk-name>/<volume-uuid>/objects/... (Redis)

`--meta` is required. A `postgres://` or `postgresql://` URL points at the \
PostgreSQL server; StudioFS always stores metadata in database `studiofs`, and \
creates that database during `init` when the server allows it. `redis://` and \
`rediss://` URLs select the Redis-compatible backend, where `init` allocates \
the volume ID and publishes the volume's initial metadata state.

The target S3 bucket is created automatically if it does not exist and the \
provided credentials allow it.")]
#[command(after_help = "\
EXAMPLES:
  AWS S3 + PostgreSQL:
    studiofs init prod --endpoint https://s3.amazonaws.com \\
      --bucket my-bucket --access-key AKIA... --secret-key wJal... \\
      --region us-east-1 --meta postgres://user:pass@db:5432

  RustFS (local) + PostgreSQL:
    studiofs init dev --endpoint http://127.0.0.1:9000 \\
      --bucket test-bucket --access-key studiofs --secret-key studiofs123 \\
      --meta postgres://studiofs:studiofs@127.0.0.1:5432

RUNTIME POLICY:
  PG batching / sync cadence and command-pool capacity are configured per
  client at mount/runtime, not stored in the volume. Use environment variables
  such as:
    STUDIOFS_PG_FLUSH_INTERVAL_SECS
    STUDIOFS_PG_FLUSH_OPS_THRESHOLD
    STUDIOFS_PG_FLUSH_IDLE_MS
    STUDIOFS_PG_SYNC_POLL_SECS
    STUDIOFS_PG_POOL_SIZE
")]
pub(crate) struct InitArgs {
    /// Disk name (used in object paths like `<name>/objects`)
    name: String,

    /// S3 endpoint URL. Use https:// for TLS or http:// to explicitly select
    /// plain HTTP transport.
    /// Examples: <https://s3.amazonaws.com>, <http://127.0.0.1:9000>.
    #[arg(long)]
    endpoint: String,

    /// S3 bucket name for file data (created if missing when permissions allow)
    #[arg(long)]
    bucket: String,

    /// S3 access key ID
    #[arg(long)]
    access_key: String,

    /// S3 secret access key
    #[arg(long)]
    secret_key: String,

    /// S3 region (defaults to us-east-1 for local S3-compatible services)
    #[arg(long, default_value = "")]
    region: String,

    /// Deprecated option. Metadata is PostgreSQL-only now.
    #[arg(long, hide = true)]
    metadata_endpoint: Option<String>,

    /// Metadata server URL: `postgres://` / `postgresql://`, or `redis://` / `rediss://` for the Redis-compatible backend.
    #[arg(long = "meta", required = true)]
    meta: String,

    /// Deprecated option. Metadata is PostgreSQL-only now.
    #[arg(long, hide = true)]
    metadata_bucket: Option<String>,

    /// Deprecated option. Metadata is PostgreSQL-only now.
    #[arg(long, hide = true)]
    metadata_access_key: Option<String>,

    /// Deprecated option. Metadata is PostgreSQL-only now.
    #[arg(long, hide = true)]
    metadata_secret_key: Option<String>,

    /// Deprecated option. Metadata is PostgreSQL-only now.
    #[arg(long, hide = true)]
    metadata_region: Option<String>,

    /// Whole days to keep native Move to Trash entries; 0 (default) disables
    /// trash. Change later with `studiofs trash-days`.
    #[arg(long, default_value_t = 0)]
    trash_days: u32,
}

impl std::fmt::Debug for InitArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InitArgs")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl InitArgs {
    pub(crate) fn dispatch(self) -> anyhow::Result<()> {
        run(InitRunRequest::from_args(self)?)
    }
}

/// Ensure a bucket is accessible, creating it if necessary.
///
/// Returns `true` if the bucket was created by this call (and thus should be
/// deleted if the overall init is aborted), or `false` if it already existed.
fn ensure_bucket_accessible(
    rt: &tokio::runtime::Runtime,
    label: &str,
    cfg: &DataStoreConfig,
) -> anyhow::Result<bool> {
    use super::test::bucket_create;

    print!("  Checking {label} bucket '{}'... ", cfg.bucket);
    std::io::stdout().flush().ok();

    let ds = DataStore::new(cfg)
        .map_err(|e| anyhow::anyhow!("cannot build {label} store client: {e}"))?;

    match rt.block_on(ds.check()) {
        Ok(()) => {
            println!("OK (exists)");
            return Ok(false);
        }
        Err(e) => {
            println!("not found — will create ({e})");
        }
    }

    print!("  Creating {label} bucket '{}'... ", cfg.bucket);
    std::io::stdout().flush().ok();
    rt.block_on(bucket_create(
        &cfg.endpoint,
        &cfg.bucket,
        &cfg.access_key,
        &cfg.secret_key,
        &cfg.region,
    ))
    .map_err(|e| {
        anyhow::anyhow!(
            "bucket '{}' not accessible and could not be created: {e}\n\
                 Tip: check credentials and ensure s3:CreateBucket permission is granted.",
            cfg.bucket
        )
    })?;
    println!("OK (created)");
    Ok(true)
}

fn check_metadata_accessible(rt: &tokio::runtime::Runtime, dsn: &str) -> anyhow::Result<()> {
    rt.block_on(async {
        let mut admin = studiofs_meta::open_shared_metadata_admin(dsn).await?;
        let result = admin.check_reachable().await;
        admin.abort().await;
        result.map_err(super::utils::shared_admin_error)
    })
}

fn volume_name_exists(rt: &tokio::runtime::Runtime, dsn: &str, name: &str) -> anyhow::Result<bool> {
    rt.block_on(async {
        let mut admin = studiofs_meta::open_shared_metadata_admin(dsn).await?;
        // An interrupted earlier `init` of this name may have left an unfinished
        // registration; the backend removes it only when it is safe to.
        let result =
            studiofs_meta::shared_metadata::admin::check_init_name(admin.as_mut(), name).await;
        admin.abort().await;
        let check = result.map_err(super::utils::shared_admin_error)?;
        if check.reclaimed {
            println!(
                "✓ Removed an unfinished registration of '{name}' left by an interrupted init."
            );
        }
        Ok(check.exists)
    })
}

fn provision_metadata_schema(rt: &tokio::runtime::Runtime, dsn: &str) -> anyhow::Result<()> {
    rt.block_on(async {
        let mut admin = studiofs_meta::open_shared_metadata_admin(dsn).await?;
        let result = admin.provision_schema().await;
        admin.abort().await;
        result.map_err(super::utils::shared_admin_error)
    })
}

// ── Main run function ─────────────────────────────────────────────────────────

fn run(request: InitRunRequest) -> anyhow::Result<()> {
    let InitRunRequest {
        name,
        object_store,
        postgres_dsn,
        deprecated_metadata,
        meta_dir,
        trash_days,
    } = request;
    let rt = tokio::runtime::Runtime::new()?;
    let postgres_dsn = rt
        .block_on(studiofs_meta::prepare_shared_metadata_dsn(&postgres_dsn))
        .map_err(super::utils::shared_admin_error)?;

    if deprecated_metadata.is_present() {
        return Err(anyhow::anyhow!(
            "--metadata-* options are removed. Metadata is selected only by --meta."
        ));
    }

    // ── 1. Ensure buckets are accessible (create if missing) ─────────────────
    println!("Checking storage backends...");
    println!();
    ensure_bucket_accessible(&rt, "data", &object_store)?;
    println!();

    println!("Checking metadata backend...");
    check_metadata_accessible(&rt, &postgres_dsn)?;
    println!("✓ Metadata connectivity check passed.");
    println!();

    provision_metadata_schema(&rt, &postgres_dsn)?;

    if volume_name_exists(&rt, &postgres_dsn, &name)? {
        return Err(anyhow::anyhow!(
            "Volume '{name}' already exists in shared metadata. Run `studiofs destroy {name}` first, then retry `studiofs init {name}`."
        ));
    }

    // ── 2. Check if metadata directory already exists ────────────────────────
    if meta_dir.exists() {
        println!("! Metadata directory already exists: {:?}", meta_dir);
        print!("  Do you want to CLEAR it and start fresh? [y/N]: ");
        std::io::stdout().flush()?;

        let mut input = String::new();
        std::io::stdin().read_line(&mut input)?;
        let input = input.trim().to_lowercase();

        if input == "y" || input == "yes" {
            info!("clearing existing metadata directory {:?}", meta_dir);
            std::fs::remove_dir_all(&meta_dir)?;
        } else {
            return Err(anyhow::anyhow!("Initialization cancelled."));
        }
    }

    // ── 3. Claim bucket ownership marker before writing any metadata ─────────
    let actual_block_size = DEFAULT_BLOCK_SIZE;
    let volume_uuid = Uuid::new_v4().to_string();
    let data_prefix = volume_data_prefix(&name, &volume_uuid, &postgres_dsn);
    let marker_backend = if studiofs_meta::schema::is_redis_meta_url(&postgres_dsn) {
        VolumeMarkerBackend::Redis
    } else {
        VolumeMarkerBackend::Postgres
    };
    let mut marker_store_config = object_store.clone();
    marker_store_config.volume_name = name.clone();
    marker_store_config.data_prefix = data_prefix.clone();
    marker_store_config.volume_uuid = volume_uuid.clone();
    let marker_store = DataStore::new(&marker_store_config)?;
    rt.block_on(claim_init_volume_marker(
        &marker_store,
        &object_store.bucket,
        &name,
        marker_backend,
    ))?;

    // ── 4. Create metadata directory and initialize local DB ─────────────────
    let mut cleanup_stage = InitMarkerCleanupStage::BeforeRemoteMetadata;
    let init_result = (|| -> anyhow::Result<FormatInfo> {
        std::fs::create_dir_all(&meta_dir)?;

        let db_path = meta_dir.join(format!("{name}.db"));
        info!("initializing volume {name:?} at {db_path:?}");

        let engine = RedbMetaEngine::open(&db_path)?;

        let encryption = EncryptionConfig::try_generate()?;
        // Same ordered shared path as `studiofs compression` / `studiofs trash-days`;
        // new volumes default to `zstd:3` compression, and peers replay this event.
        let default_compression = studiofs_meta::trash::CompressionPolicy::zstd_default();
        let (uid, gid) = get_current_ids();

        // One admin session spans create, seed, and settings: the Redis backend keeps the
        // ID from `create_volume` pending until `seed_initial_metadata_state` on this session.
        let mut admin = rt
            .block_on(studiofs_meta::open_shared_metadata_admin(&postgres_dsn))
            .map_err(super::utils::shared_admin_error)?;
        let outcome = rt.block_on(async {
            let provisioning = validate_volume_crypto_provisioning(actual_block_size, &encryption)?;
            cleanup_stage = InitMarkerCleanupStage::RemoteMetadataAttempted;
            let postgres_volume_id = match admin
                .create_volume(&name, &volume_uuid, encryption.enabled, &provisioning)
                .await
            {
                Ok(id) => id,
                Err(err) => {
                    if is_confirmed_create_volume_precommit_rejection(&err) {
                        cleanup_stage = InitMarkerCleanupStage::CreateVolumeRejectedPreCommit;
                    }
                    return Err(super::utils::shared_admin_error(err));
                }
            };

            // ── 6. Persist format info ────────────────────────────────────────
            let format_info = FormatInfo {
                format_version: CURRENT_FORMAT_VERSION,
                name: name.clone(),
                uuid: volume_uuid.clone(),
                endpoint: object_store.endpoint.clone(),
                bucket: object_store.bucket.clone(),
                access_key: object_store.access_key.clone(),
                secret_key: object_store.secret_key.clone(),
                region: object_store.region.clone(),
                data_prefix: data_prefix.clone(),
                metadata: studiofs_meta::schema::shared_metadata_config(
                    &postgres_dsn,
                    postgres_volume_id,
                ),
                encryption,
                block_size: actual_block_size,
            };
            engine.set_format_info(&format_info)?;

            // Initialize root inode owned by the current user
            engine.init_root(uid, gid)?;
            let checkpoint_bytes = engine.export_serving_checkpoint_bytes()?;
            let format_info_bytes = serde_json::to_vec(&format_info)?;
            admin
                .seed_initial_metadata_state(
                    postgres_volume_id,
                    &checkpoint_bytes,
                    &format_info_bytes,
                )
                .await
                .map_err(super::utils::shared_admin_error)?;

            let settings = async {
                let now_ms = i64::try_from(
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)?
                        .as_millis(),
                )?;
                let client_id = format!("cli-init-{}", Uuid::new_v4());
                admin
                    .set_initial_volume_settings(
                        postgres_volume_id,
                        default_compression,
                        trash_days,
                        &client_id,
                        now_ms,
                    )
                    .await?
                    .ok_or_else(|| anyhow::anyhow!("new volume settings changed concurrently"))?;
                Ok::<_, anyhow::Error>(())
            }
            .await;
            settings.map_err(|error| {
                if trash_days > 0 {
                    anyhow::anyhow!(
                        "Volume was created with default settings; setting compression ({default_compression}) and trash days failed ({error}). Retry with `studiofs compression {name} {default_compression}` and `studiofs trash-days {name} {trash_days}`."
                    )
                } else {
                    anyhow::anyhow!(
                        "Volume was created with compression disabled; setting compression ({default_compression}) failed ({error}). Retry with `studiofs compression {name} {default_compression}`."
                    )
                }
            })?;
            Ok::<_, anyhow::Error>(format_info)
        });
        rt.block_on(admin.abort());
        drop(engine);
        outcome
    })();
    let format_info = match init_result {
        Ok(info) => info,
        Err(err) => {
            if should_delete_claimed_marker_on_init_failure(cleanup_stage) {
                if let Err(cleanup_err) = rt.block_on(marker_store.delete_volume_marker()) {
                    warn!(
                        volume = %name,
                        error = %cleanup_err,
                        "failed to remove newly claimed bucket ownership marker after init failure"
                    );
                }
            } else {
                warn!(
                    volume = %name,
                    uuid = %volume_uuid,
                    "leaving newly claimed bucket ownership marker in place after init failure because remote metadata creation may have committed"
                );
            }
            return Err(err);
        }
    };
    super::mount::write_marker_verified_record(&meta_dir, &format_info);
    let db_path = meta_dir.join(format!("{name}.db"));
    if trash_days > 0 {
        println!("✓ Trash keeps native Move to Trash entries for {trash_days} day(s).");
    }

    // Redis volumes cannot open the mounted engine yet (SFS-1168).
    if format_info.metadata.backend != studiofs_meta::MetadataBackend::RedisCompatible {
        let primed_engine = open_meta_engine_with_options(
            &db_path,
            MetaOpenOptions {
                background_poll: false,
                ..Default::default()
            },
        )?;
        drop(primed_engine);
    }

    // ── 7. Report success ─────────────────────────────────────────────────────
    info!("volume {name:?} initialized successfully");
    write_success_summary(&mut std::io::stdout().lock(), &format_info, &db_path)?;
    Ok(())
}

fn write_success_summary(
    output: &mut impl Write,
    format_info: &FormatInfo,
    db_path: &Path,
) -> std::io::Result<()> {
    let name = &format_info.name;
    writeln!(output, "✓ Volume '{}' initialized", name)?;
    writeln!(output, "  UUID:       {}", format_info.uuid)?;
    writeln!(
        output,
        "  Block size: {} bytes ({} MiB)",
        format_info.block_size,
        format_info.block_size / (1024 * 1024)
    )?;
    writeln!(output, "  Data endpoint: {}", format_info.endpoint)?;
    writeln!(output, "  Data bucket:   {}", format_info.bucket)?;
    if let Some(pg) = &format_info.metadata.postgres {
        writeln!(output, "  Metadata backend: Postgres")?;
        writeln!(output, "  Volume ID: {}", pg.volume_id)?;
    }
    // The Redis URL may carry credentials, so only the backend and volume ID are shown.
    if let Some(redis) = &format_info.metadata.redis {
        writeln!(output, "  Metadata backend: Redis")?;
        writeln!(output, "  Volume ID: {}", redis.volume_id)?;
    }
    writeln!(output, "  Metadata:   {:?}", db_path)?;
    writeln!(output)?;
    writeln!(
        output,
        "Run `studiofs mount {} <mount-point>` to mount.",
        name
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InitMarkerCleanupStage {
    /// Failed locally or during preflight before any remote metadata write was attempted.
    BeforeRemoteMetadata,
    /// `admin.create_volume` failed with a definitive pre-commit rejection (e.g. already exists).
    CreateVolumeRejectedPreCommit,
    /// Remote metadata creation or seeding was attempted and may have committed.
    RemoteMetadataAttempted,
}

fn is_confirmed_create_volume_precommit_rejection(err: &studiofs_meta::MetaError) -> bool {
    match err {
        studiofs_meta::MetaError::EntryExists { .. } => true,
        studiofs_meta::MetaError::Storage(msg) => {
            let lower = msg.to_ascii_lowercase();
            lower.contains("already exists")
                || lower.contains("duplicate key")
                || lower.contains("unique constraint")
        }
        _ => false,
    }
}

fn should_delete_claimed_marker_on_init_failure(stage: InitMarkerCleanupStage) -> bool {
    matches!(
        stage,
        InitMarkerCleanupStage::BeforeRemoteMetadata
            | InitMarkerCleanupStage::CreateVolumeRejectedPreCommit
    )
}

async fn claim_init_volume_marker(
    store: &DataStore,
    bucket: &str,
    name: &str,
    backend: VolumeMarkerBackend,
) -> anyhow::Result<()> {
    match store.claim_volume_marker(backend).await? {
        VolumeMarkerClaim::Claimed(_) => Ok(()),
        VolumeMarkerClaim::Foreign(existing) | VolumeMarkerClaim::AlreadyOurs(existing) => {
            Err(anyhow::anyhow!(
                "Bucket '{bucket}' already has a volume ownership marker for '{name}' \
                 owned by volume UUID {} (backend: {}). Refusing init to protect existing data.",
                existing.uuid,
                existing.backend
            ))
        }
    }
}

/// The S3 data prefix recorded for a new volume. A Redis-backed volume's prefix
/// is scoped by its UUID, so its full destroy deletes only its own objects even
/// after the name is reused (SFS-1169).
fn volume_data_prefix(name: &str, uuid: &str, meta_url: &str) -> String {
    if studiofs_meta::schema::is_redis_meta_url(meta_url) {
        format!("{name}/{uuid}/objects/")
    } else {
        format!("{name}/objects/")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::error::ErrorKind;

    #[test]
    fn init_scopes_only_a_redis_volume_data_prefix_by_uuid() {
        let uuid = "1a4c0fe2-8550-4892-952c-5ec26c0e0d8d";
        assert_eq!(
            volume_data_prefix("vol", uuid, "redis://127.0.0.1:6379/0"),
            format!("vol/{uuid}/objects/")
        );
        assert_eq!(
            volume_data_prefix("vol", uuid, "rediss://cache.example:6380/0"),
            format!("vol/{uuid}/objects/")
        );
        for pg in [
            "postgres://db.example/studiofs",
            "host=db.example dbname=studiofs",
        ] {
            assert_eq!(volume_data_prefix("vol", uuid, pg), "vol/objects/");
        }
    }

    #[test]
    fn init_success_summary_omits_postgres_credentials() {
        const PASSWORD: &str = "SFS859_SYNTHETIC_PASSWORD";
        for dsn in [
            format!("postgres://synthetic-user:{PASSWORD}@db.example.invalid/studiofs"),
            format!(
                "host=db.example.invalid user=synthetic-user password='{PASSWORD}' dbname=studiofs"
            ),
        ] {
            let format_info = FormatInfo {
                format_version: CURRENT_FORMAT_VERSION,
                name: "summary-volume".into(),
                uuid: "summary-uuid".into(),
                endpoint: "https://s3.example.invalid".into(),
                bucket: "summary-bucket".into(),
                access_key: "synthetic-access-key".into(),
                secret_key: "synthetic-secret-key".into(),
                region: "us-east-1".into(),
                data_prefix: "summary-volume/objects/".into(),
                metadata: MetadataConfig {
                    redis: None,
                    backend: MetadataBackend::Postgres,
                    remote: None,
                    postgres: Some(PostgresConfig {
                        url: dsn,
                        volume_id: 42,
                    }),
                },
                encryption: EncryptionConfig::new([0; ENCRYPTION_KEY_LENGTH]),
                block_size: DEFAULT_BLOCK_SIZE,
            };
            let mut output = Vec::new();
            write_success_summary(&mut output, &format_info, Path::new("summary-volume.db"))
                .expect("write init success summary");
            let summary = String::from_utf8(output).unwrap();
            assert!(summary.contains("Volume 'summary-volume' initialized"));
            assert!(summary.contains("summary-uuid"));
            assert!(summary.contains("Metadata backend: Postgres"));
            assert!(summary.contains("Volume ID: 42"));
            for marker in [
                PASSWORD,
                "synthetic-user",
                "db.example.invalid",
                "synthetic-access-key",
                "synthetic-secret-key",
            ] {
                assert!(!summary.contains(marker), "DSN leaked in summary");
            }
        }
    }

    #[test]
    fn init_success_summary_reports_redis_binding_without_url() {
        const PASSWORD: &str = "SFS1048_SYNTHETIC_PASSWORD";
        let url = format!("rediss://synthetic-user:{PASSWORD}@redis.example.invalid:6380/0");
        let format_info = FormatInfo {
            format_version: CURRENT_FORMAT_VERSION,
            name: "summary-volume".into(),
            uuid: "summary-uuid".into(),
            endpoint: "https://s3.example.invalid".into(),
            bucket: "summary-bucket".into(),
            access_key: "synthetic-access-key".into(),
            secret_key: "synthetic-secret-key".into(),
            region: "us-east-1".into(),
            data_prefix: "summary-volume/objects/".into(),
            metadata: studiofs_meta::schema::shared_metadata_config(&url, 7),
            encryption: EncryptionConfig::new([0; ENCRYPTION_KEY_LENGTH]),
            block_size: DEFAULT_BLOCK_SIZE,
        };
        let mut output = Vec::new();
        write_success_summary(&mut output, &format_info, Path::new("summary-volume.db"))
            .expect("write init success summary");
        let summary = String::from_utf8(output).unwrap();
        assert!(summary.contains("Metadata backend: Redis"));
        assert!(summary.contains("Volume ID: 7"));
        for marker in [PASSWORD, "synthetic-user", "redis.example.invalid"] {
            assert!(!summary.contains(marker), "Redis URL leaked in summary");
        }
    }

    #[test]
    fn init_debug_omits_credentials_and_deprecated_metadata_options() {
        const MARKERS: &[&str] = &[
            "synthetic-url-user",
            "synthetic-url-password",
            "synthetic-keyword-user",
            "synthetic-keyword-password",
            "synthetic-access-key",
            "synthetic-secret-key",
            "synthetic-metadata-endpoint",
            "synthetic-metadata-bucket",
            "synthetic-metadata-access-key",
            "synthetic-metadata-secret-key",
            "synthetic-metadata-region",
        ];

        for dsn in [
            "postgres://synthetic-url-user:synthetic-url-password@db.example.invalid/studiofs",
            "host=db.example.invalid user=synthetic-keyword-user password=synthetic-keyword-password dbname=studiofs",
        ] {
            let cli = crate::cli::parse_for_test(&[
                "init",
                "debug-volume",
                "--endpoint",
                "https://s3.example.invalid",
                "--bucket",
                "debug-bucket",
                "--access-key",
                "synthetic-access-key",
                "--secret-key",
                "synthetic-secret-key",
                "--meta",
                dsn,
                "--metadata-endpoint",
                "synthetic-metadata-endpoint",
                "--metadata-bucket",
                "synthetic-metadata-bucket",
                "--metadata-access-key",
                "synthetic-metadata-access-key",
                "--metadata-secret-key",
                "synthetic-metadata-secret-key",
                "--metadata-region",
                "synthetic-metadata-region",
            ])
            .unwrap();
            let crate::cli::Commands::Init(args) = &cli.command else {
                panic!("expected init command");
            };

            let args_debug = format!("{args:?}");
            let command_debug = format!("{:?}", cli.command);
            assert!(args_debug.contains("debug-volume"));
            assert!(command_debug.contains("debug-volume"));
            for marker in MARKERS {
                assert!(
                    !args_debug.contains(marker),
                    "InitArgs Debug leaked {marker}"
                );
                assert!(
                    !command_debug.contains(marker),
                    "Commands Debug leaked {marker}"
                );
            }
        }
    }

    #[test]
    fn init_parses_required_runtime_args() {
        let cli = crate::cli::parse_for_test(&[
            "init",
            "vol",
            "--endpoint",
            "http://127.0.0.1:9000",
            "--bucket",
            "bucket",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--meta",
            "postgres://u:p@127.0.0.1:5432",
        ])
        .unwrap();

        match cli.command {
            crate::cli::Commands::Init(InitArgs {
                name,
                endpoint,
                bucket,
                access_key,
                secret_key,
                meta,
                ..
            }) => {
                assert_eq!(name, "vol");
                assert_eq!(endpoint, "http://127.0.0.1:9000");
                assert_eq!(bucket, "bucket");
                assert_eq!(access_key, "ak");
                assert_eq!(secret_key, "sk");
                assert_eq!(meta, "postgres://u:p@127.0.0.1:5432");
            }
            other => panic!("expected Init, got {other:?}"),
        }
    }

    #[test]
    fn init_rejects_block_size_flag() {
        let err = match crate::cli::parse_for_test(&[
            "init",
            "vol",
            "--endpoint",
            "http://127.0.0.1:9000",
            "--bucket",
            "test",
            "--access-key",
            "ak",
            "--secret-key",
            "sk",
            "--meta",
            "postgres://u:p@127.0.0.1:5432",
            "--block-size",
            "4MB",
        ]) {
            Ok(_) => panic!("expected clap error for removed --block-size"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::UnknownArgument);
    }

    #[test]
    fn init_request_accepts_explicit_http_endpoint() {
        let cli = crate::cli::parse_for_test(&[
            "init",
            "vol",
            "--endpoint",
            "http://192.168.1.20:10000",
            "--bucket",
            "bucket",
            "--access-key",
            "access-key",
            "--secret-key",
            "secret-key",
            "--meta",
            "postgres://u:p@127.0.0.1:5432",
        ])
        .unwrap();

        let crate::cli::Commands::Init(args) = cli.command else {
            panic!("expected init command");
        };
        let request =
            InitRunRequest::from_args(args).expect("explicit http endpoint should be accepted");

        assert_eq!(request.object_store.endpoint, "http://192.168.1.20:10000");
    }

    #[test]
    fn init_pg_schema_provisions_volume_encryption_metadata() {
        let ddl = studiofs_meta::pg_engine::schema::studiofs_pg_schema_sql();

        assert!(ddl.contains("CREATE TABLE IF NOT EXISTS file_lock_leases"));
        assert!(ddl.contains("CREATE TABLE IF NOT EXISTS volume_crypto_keys"));
        assert!(ddl.contains("encryption_enabled BOOLEAN NOT NULL DEFAULT TRUE"));
        assert!(ddl.contains("encryption_format_version SMALLINT NOT NULL DEFAULT 1"));
        assert!(ddl.contains("active_crypto_key_id INTEGER NOT NULL DEFAULT 1"));
        assert!(ddl.contains("PRIMARY KEY (vol, key_id)"));
    }

    #[test]
    #[ignore = "requires STUDIOFS_TEST_PG_DSN in the process environment or workspace .env"]
    fn init_repairs_existing_schema_before_volume_guard() {
        let dsn = std::env::var("STUDIOFS_TEST_PG_DSN")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .or_else(|| {
                let env_path = studiofs_test_support::workspace_root().join(".env");
                if !env_path.is_file() {
                    return None;
                }
                dotenvy::from_path_iter(env_path)
                    .unwrap_or_else(|error| {
                        panic!("failed to load workspace .env for PostgreSQL init tests: {error}")
                    })
                    .map(|entry| {
                        entry.unwrap_or_else(|error| {
                            panic!(
                                "failed to parse workspace .env for PostgreSQL init tests: {error}"
                            )
                        })
                    })
                    .find_map(|(key, value)| (key == "STUDIOFS_TEST_PG_DSN").then_some(value))
            })
            .filter(|value| !value.trim().is_empty())
            .expect(
                "set STUDIOFS_TEST_PG_DSN or add it to workspace .env to run PostgreSQL init tests",
            );
        let schema = crate::cli::pg_test_schema::PgTestSchema::new(&dsn)
            .expect("create isolated PostgreSQL schema");
        let dsn = schema.dsn();
        let rt = tokio::runtime::Runtime::new().expect("create test runtime");
        let name = format!("sfs642-schema-upgrade-{}", Uuid::new_v4());
        let uuid = Uuid::new_v4().to_string();

        rt.block_on(async {
            let (mut client, connection) = studiofs_meta::connect_studiofs_postgres(dsn)
                .await
                .expect("connect to test PostgreSQL");
            let conn_task = tokio::spawn(async move {
                let _ = connection.await;
            });
            let tx = client.transaction().await.expect("start setup transaction");
            studiofs_meta::pg_engine::schema::ensure_studiofs_pg_schema(&tx)
                .await
                .expect("create test schema");
            tx.execute(
                "INSERT INTO volumes (name, uuid, block_size) VALUES ($1, $2, $3)",
                &[&name, &uuid, &8192_i32],
            )
            .await
            .expect("insert pre-existing volume");
            // A pre-0.2.5 database has no `core` registry row (SFS-1005).
            tx.batch_execute(
                "DROP TABLE file_lock_leases; DELETE FROM studiofs_schema_components WHERE component = 'core'",
            )
            .await
            .expect("remove the new schema table from the legacy fixture");
            tx.commit().await.expect("commit legacy fixture");
            conn_task.abort();
        });

        let schema_result = provision_metadata_schema(&rt, dsn);
        let volume_result = volume_name_exists(&rt, dsn, &name);
        let lock_table_result = rt.block_on(async {
            let (client, connection) = studiofs_meta::connect_studiofs_postgres(dsn).await?;
            let conn_task = tokio::spawn(async move {
                let _ = connection.await;
            });
            let row = client
                .query_one("SELECT to_regclass('file_lock_leases') IS NOT NULL", &[])
                .await?;
            conn_task.abort();
            Ok::<bool, anyhow::Error>(row.get(0))
        });
        schema_result.expect("init should repair the legacy PostgreSQL schema");
        assert!(
            volume_result.expect("look up the pre-existing volume"),
            "schema repair must happen before the existing-volume guard"
        );
        assert!(
            lock_table_result.expect("check repaired schema"),
            "schema repair must recreate file_lock_leases"
        );
    }

    #[test]
    fn active_crypto_key_row_uses_format_encryption_config() {
        let encryption = EncryptionConfig::new([0xC7; studiofs_meta::ENCRYPTION_KEY_LENGTH]);
        let row = VolumeCryptoKeyRecord::from_encryption(&encryption);
        assert_eq!(row.algorithm, "xchacha20poly1305-v1");
        assert_eq!(
            row.key_material,
            [0xC7; studiofs_meta::ENCRYPTION_KEY_LENGTH]
        );
        assert_eq!(row.state, "active");
    }

    #[tokio::test]
    async fn init_marker_claim_refuses_existing_pg_or_redis_marker() {
        let raw = opendal::Operator::new(opendal::services::Memory::default()).unwrap();
        let make_store = |uuid: &str, data_prefix: &str| {
            DataStore::with_operator_for_test(
                &DataStoreConfig {
                    endpoint: "https://s3.example.invalid".into(),
                    bucket: "shared-bucket".into(),
                    access_key: "ak".into(),
                    secret_key: "sk".into(),
                    region: "us-east-1".into(),
                    volume_name: "proj".into(),
                    data_prefix: data_prefix.into(),
                    volume_uuid: uuid.into(),
                    crypto: DataStoreCryptoConfig::from(EncryptionConfig::new(
                        [0x11; ENCRYPTION_KEY_LENGTH],
                    )),
                    rotating_credentials: None,
                },
                raw.clone(),
            )
            .unwrap()
        };

        // Postgres init claims the marker first.
        let pg_store = make_store("pg-uuid-1", "proj/objects/");
        claim_init_volume_marker(
            &pg_store,
            "shared-bucket",
            "proj",
            VolumeMarkerBackend::Postgres,
        )
        .await
        .expect("first PG init should claim marker");

        // Second init on Redis with the same name refuses and preserves the PG marker.
        let redis_store = make_store("redis-uuid-2", "proj/redis-uuid-2/objects/");
        let err = claim_init_volume_marker(
            &redis_store,
            "shared-bucket",
            "proj",
            VolumeMarkerBackend::Redis,
        )
        .await
        .expect_err("Redis init must refuse when PG marker exists");
        let msg = err.to_string();
        assert!(msg.contains("pg-uuid-1"), "{msg}");
        assert!(msg.contains("postgres"), "{msg}");

        // Second init on Postgres with a new UUID also refuses.
        let pg_store_2 = make_store("pg-uuid-3", "proj/objects/");
        let err = claim_init_volume_marker(
            &pg_store_2,
            "shared-bucket",
            "proj",
            VolumeMarkerBackend::Postgres,
        )
        .await
        .expect_err("second PG init must refuse when PG marker exists");
        assert!(err.to_string().contains("pg-uuid-1"));

        // Reverse direction: after clearing the marker, Redis claims first and PG refuses.
        pg_store.delete_volume_marker().await.unwrap();
        claim_init_volume_marker(
            &redis_store,
            "shared-bucket",
            "proj",
            VolumeMarkerBackend::Redis,
        )
        .await
        .expect("Redis init should claim empty marker");
        let err = claim_init_volume_marker(
            &pg_store_2,
            "shared-bucket",
            "proj",
            VolumeMarkerBackend::Postgres,
        )
        .await
        .expect_err("PG init must refuse when Redis marker exists");
        let msg = err.to_string();
        assert!(msg.contains("redis-uuid-2"), "{msg}");
        assert!(msg.contains("redis"), "{msg}");
    }

    #[test]
    fn init_marker_cleanup_only_deletes_when_non_commit_is_confirmed() {
        assert!(should_delete_claimed_marker_on_init_failure(
            InitMarkerCleanupStage::BeforeRemoteMetadata
        ));
        assert!(should_delete_claimed_marker_on_init_failure(
            InitMarkerCleanupStage::CreateVolumeRejectedPreCommit
        ));
        assert!(!should_delete_claimed_marker_on_init_failure(
            InitMarkerCleanupStage::RemoteMetadataAttempted
        ));

        assert!(is_confirmed_create_volume_precommit_rejection(
            &studiofs_meta::MetaError::EntryExists {
                parent: 1,
                name: "proj".into(),
            }
        ));
        assert!(is_confirmed_create_volume_precommit_rejection(
            &studiofs_meta::MetaError::Storage(
                "duplicate key value violates unique constraint \"volumes_name_key\"".into()
            )
        ));
        assert!(is_confirmed_create_volume_precommit_rejection(
            &studiofs_meta::MetaError::Storage("volume 'proj' already exists".into())
        ));
        assert!(!is_confirmed_create_volume_precommit_rejection(
            &studiofs_meta::MetaError::Storage("connection reset by peer".into())
        ));
        assert!(!is_confirmed_create_volume_precommit_rejection(
            &studiofs_meta::MetaError::Storage("WAIT timeout after commit".into())
        ));
    }
}
