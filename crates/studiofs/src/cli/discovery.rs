//! `studiofs discover` — attach local metadata DB to an existing shared volume (PostgreSQL or Redis).

use clap::Args;
use std::path::Path;
use studiofs_meta::redis_engine::keyspace::DEFAULT_REDIS_KEY_PREFIX;
use studiofs_meta::schema::is_redis_meta_url;
use studiofs_meta::shared_metadata::admin::SharedAdminError;
use studiofs_meta::{
    FormatInfo, MetadataBackend, RedbMetaEngine, decode_format_info as decode_persisted_format_info,
};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum DiscoveryError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Meta(#[from] studiofs_meta::MetaError),
    #[error("{0}")]
    Message(String),
}

pub type DiscoveryResult<T> = std::result::Result<T, DiscoveryError>;

#[derive(Debug, Args)]
#[command(
    about = "Discover an existing PostgreSQL-backed volume and create local metadata for this client"
)]
#[command(long_about = "\
Download a compatible PostgreSQL checkpoint for an existing shared volume and \
create the local metadata cache for this client.

Use this on additional machines or user profiles after the volume was created \
with `studiofs init`. Discovery checks the replay tail and installs one validated local checkpoint; runtime \
convergence starts later when the local metadata engine is mounted.")]
#[command(after_help = "\
EXAMPLES:
  Discover a volume from PostgreSQL:
    studiofs discover myvolume \\
      --meta postgres://studiofs:studiofs@127.0.0.1:5432
")]
pub(crate) struct DiscoverArgs {
    /// Volume name to discover
    name: String,

    /// Metadata server URL: `postgres://` / `postgresql://` (database `studiofs`) or `redis://` / `rediss://`
    #[arg(long = "meta")]
    meta: String,
}

impl DiscoverArgs {
    pub(crate) fn dispatch(self) -> anyhow::Result<()> {
        let meta_dir = super::utils::get_default_meta_dir(&self.name)?;
        run(&self.name, &self.meta, &meta_dir)?;
        Ok(())
    }
}

struct DiscoveredState {
    volume_id: i64,
    checkpoint_version: i64,
    serving_checkpoint: Vec<u8>,
    format_info: FormatInfo,
}

/// Builds the local binding from the remote format, replacing the remote's
/// endpoint with this client's own `binding_dsn`. Fails closed if the remote
/// backend does not match the `--meta` scheme, so a binding is never rewritten
/// to a different backend.
fn bind_discovered_format(
    format_info_bytes: &[u8],
    binding_dsn: &str,
    volume_id: i64,
) -> DiscoveryResult<FormatInfo> {
    let mut format_info = decode_persisted_format_info(format_info_bytes)?;
    let backend = format_info.metadata.backend;
    if is_redis_meta_url(binding_dsn) != (backend == MetadataBackend::RedisCompatible) {
        return Err(DiscoveryError::Message(
            "discovered format backend does not match the --meta scheme".to_string(),
        ));
    }
    match backend {
        MetadataBackend::Postgres => {
            let pg = format_info.metadata.postgres.as_mut().ok_or_else(|| {
                DiscoveryError::Message("discovered format is not postgres-backed".to_string())
            })?;
            pg.url = binding_dsn.to_owned();
        }
        MetadataBackend::RedisCompatible => {
            let redis = format_info.metadata.redis.as_mut().ok_or_else(|| {
                DiscoveryError::Message("discovered format is not redis-backed".to_string())
            })?;
            if redis.volume_id != volume_id {
                return Err(DiscoveryError::Message(
                    "discovered Redis volume id does not match the checkpoint".to_string(),
                ));
            }
            // The descriptor was read under the default keyspace prefix, so a
            // different stored prefix would bind this cache to another keyspace.
            if redis.key_prefix != DEFAULT_REDIS_KEY_PREFIX {
                return Err(DiscoveryError::Message(
                    "discovered Redis key prefix does not match this build's default".to_string(),
                ));
            }
            redis.url = binding_dsn.to_owned();
        }
        MetadataBackend::RedbLocal => {
            return Err(DiscoveryError::Message(
                "discovered format is not shared-remote".to_string(),
            ));
        }
    }
    Ok(format_info)
}

fn load_remote_discovery_state(name: &str, meta_dsn: &str) -> DiscoveryResult<DiscoveredState> {
    let (binding_dsn, descriptor) = crate::runtime_bridge::block_on(async move {
        let binding_dsn = studiofs_meta::resolve_shared_metadata_dsn(meta_dsn)?;
        let mut admin = studiofs_meta::open_shared_metadata_admin(&binding_dsn).await?;
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            admin.read_discovery_checkpoint(name),
        )
        .await;
        admin.abort().await;
        let descriptor = result
            .map_err(|_| DiscoveryError::Message("discovery timed out".into()))?
            .map_err(discovery_error)?;
        Ok::<_, DiscoveryError>((binding_dsn, descriptor))
    })?;
    let format_info = bind_discovered_format(
        &descriptor.format_info_bytes,
        &binding_dsn,
        descriptor.volume_id,
    )?;
    super::utils::validate_local_volume(name, &format_info)?;
    if format_info.uuid != descriptor.volume_uuid {
        return Err(DiscoveryError::Message(
            "Checkpoint volume identity mismatch".into(),
        ));
    }

    Ok(DiscoveredState {
        volume_id: descriptor.volume_id,
        checkpoint_version: descriptor.checkpoint_version,
        serving_checkpoint: descriptor.checkpoint_bytes,
        format_info,
    })
}

fn discovery_error(error: SharedAdminError) -> DiscoveryError {
    match error {
        SharedAdminError::Operation(failure) => DiscoveryError::Message(format!(
            "discover query failed ({})",
            failure.code.as_deref().unwrap_or("connection error")
        )),
        SharedAdminError::VolumeNameNotFound { name } => DiscoveryError::Message(format!(
            "volume '{name}' not found or not initialized in metadata_state (run init + first sync)"
        )),
        SharedAdminError::Meta(error) => DiscoveryError::Meta(error),
        other => DiscoveryError::Message(other.to_string()),
    }
}

fn install_staged_database(staged_db_path: &Path, active_db_path: &Path) -> DiscoveryResult<()> {
    std::fs::hard_link(staged_db_path, active_db_path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::AlreadyExists {
            return DiscoveryError::Message(format!(
                "local metadata already exists at {} (remove it first or use another name)",
                active_db_path.display()
            ));
        }
        if is_hard_link_unsupported(&error) {
            return DiscoveryError::Message(format!(
                "cannot atomically install local metadata at {}: the filesystem does not support hard links",
                active_db_path.display()
            ));
        }
        DiscoveryError::Io(error)
    })
}

fn is_hard_link_unsupported(error: &std::io::Error) -> bool {
    if error.kind() == std::io::ErrorKind::Unsupported {
        return true;
    }

    #[cfg(windows)]
    {
        // FAT/exFAT may report missing hard-link support as these Win32 codes,
        // which std maps to ErrorKind::Uncategorized.
        match error.raw_os_error() {
            Some(code) => code == 1 || code == 50, // ERROR_INVALID_FUNCTION / ERROR_NOT_SUPPORTED
            None => false,
        }
    }
    #[cfg(unix)]
    {
        // FAT/exFAT may report missing hard-link support as EPERM rather than
        // the Unsupported error kind.
        error.raw_os_error() == Some(libc::EPERM)
    }
    #[cfg(not(any(unix, windows)))]
    {
        false
    }
}

#[cfg(unix)]
fn sync_metadata_directory(meta_dir: &Path) {
    // The redb file sync above is the required durability barrier. Directory
    // fsync is an additional best-effort hint: once the complete database has
    // been linked into the active name, returning an error here would leave a
    // valid database installed while making a retry impossible.
    let _ = std::fs::File::open(meta_dir).and_then(|directory| directory.sync_all());
}

#[cfg(not(unix))]
fn sync_metadata_directory(_meta_dir: &Path) {
    // Windows does not provide a portable directory-handle fsync operation.
}

fn ensure_active_database_absent(active_db_path: &Path) -> DiscoveryResult<()> {
    match std::fs::symlink_metadata(active_db_path) {
        Ok(_) => Err(DiscoveryError::Message(format!(
            "local metadata already exists at {} (remove it first or use another name)",
            active_db_path.display()
        ))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(DiscoveryError::Io(error)),
    }
}

fn create_local_snapshot(
    name: &str,
    meta_dir: &Path,
    state: DiscoveredState,
) -> DiscoveryResult<std::path::PathBuf> {
    let DiscoveredState {
        checkpoint_version,
        serving_checkpoint,
        format_info,
        ..
    } = state;
    if checkpoint_version < 0 {
        return Err(DiscoveryError::Message(
            "discovered checkpoint version must not be negative".to_string(),
        ));
    }

    super::utils::create_private_dir_all(meta_dir)?;
    let active_db_path = meta_dir.join(format!("{name}.db"));
    ensure_active_database_absent(&active_db_path)?;

    let temp_dir = tempfile::Builder::new()
        .prefix(".discover-")
        .tempdir_in(meta_dir)?;
    let temp_db_path = temp_dir.path().join(format!("{name}.db"));

    let engine = RedbMetaEngine::open(&temp_db_path)?;
    engine.initialize_discovered_checkpoint(
        &format_info,
        &serving_checkpoint,
        checkpoint_version,
    )?;
    drop(engine);

    // A hard link is atomic and no-replace, and fails if another process
    // installed the active database while this checkpoint was being staged.
    install_staged_database(&temp_db_path, &active_db_path)?;
    sync_metadata_directory(meta_dir);

    Ok(active_db_path)
}

pub fn run(name: &str, meta_dsn: &str, meta_dir: &Path) -> DiscoveryResult<()> {
    let active_db_path = meta_dir.join(format!("{name}.db"));
    ensure_active_database_absent(&active_db_path)?;

    let discovered = load_remote_discovery_state(name, meta_dsn)?;
    let volume_id = discovered.volume_id;
    let backend = discovered.format_info.metadata.backend;
    let db_path = create_local_snapshot(name, meta_dir, discovered)?;
    for line in discover_summary_lines(name, &db_path, backend, volume_id) {
        println!("{line}");
    }
    Ok(())
}

fn discover_summary_lines(
    name: &str,
    db_path: &Path,
    backend: MetadataBackend,
    volume_id: i64,
) -> [String; 4] {
    let backend_label = if backend == MetadataBackend::RedisCompatible {
        "Redis"
    } else {
        "Postgres"
    };
    [
        format!("✓ Volume '{name}' discovered"),
        format!("  Local metadata: {}", db_path.display()),
        format!("  {backend_label} volume_id: {volume_id}"),
        format!("Run `studiofs mount {name} <mount-point>` to mount."),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use studiofs_meta::{
        FormatInfoDataStore, MetaInodes, MetadataBackend, MetadataConfig, PostgresConfig,
    };

    #[test]
    fn discover_parses_name_and_meta_dsn() {
        let cli = crate::cli::parse_for_test(&[
            "discover",
            "vol",
            "--meta",
            "postgres://studiofs:studiofs@127.0.0.1:5432",
        ])
        .unwrap();

        match cli.command {
            crate::cli::Commands::Discover(DiscoverArgs { name, meta }) => {
                assert_eq!(name, "vol");
                assert_eq!(meta, "postgres://studiofs:studiofs@127.0.0.1:5432");
            }
            other => panic!("expected Discover, got {other:?}"),
        }
    }

    #[test]
    fn discover_summary_offers_mount_hint_for_both_shared_backends() {
        let db_path = Path::new("meta").join("vol.db");
        for (backend, id_line) in [
            (MetadataBackend::Postgres, "  Postgres volume_id: 7"),
            (MetadataBackend::RedisCompatible, "  Redis volume_id: 7"),
        ] {
            assert_eq!(
                discover_summary_lines("vol", &db_path, backend, 7),
                [
                    "✓ Volume 'vol' discovered".to_string(),
                    format!("  Local metadata: {}", db_path.display()),
                    id_line.to_string(),
                    "Run `studiofs mount vol <mount-point>` to mount.".to_string(),
                ]
            );
        }
    }

    fn test_discovered_state(serving_checkpoint: Vec<u8>) -> DiscoveredState {
        let mut format_info = FormatInfo::new(
            "discovered".to_string(),
            "discovered-uuid".to_string(),
            FormatInfoDataStore {
                endpoint: "http://127.0.0.1:9000".to_string(),
                bucket: "studiofs-test".to_string(),
                access_key: "test".to_string(),
                secret_key: "test".to_string(),
                region: "us-east-1".to_string(),
            },
            4,
        )
        .expect("create test format info");
        format_info.metadata = MetadataConfig {
            redis: None,
            backend: MetadataBackend::Postgres,
            remote: None,
            postgres: Some(PostgresConfig {
                url: "postgres://studiofs@localhost/studiofs".to_string(),
                volume_id: 7,
            }),
        };

        DiscoveredState {
            volume_id: 7,
            checkpoint_version: 42,
            serving_checkpoint,
            format_info,
        }
    }

    #[test]
    fn discover_installs_checkpoint_without_opening_runtime_engine() {
        let client = tempfile::tempdir().expect("create client directory");
        let meta_dir =
            super::super::utils::default_meta_dir_in_client_root(client.path(), "discovered")
                .unwrap();
        let checkpoint_dir = tempfile::tempdir().expect("create checkpoint source directory");
        let checkpoint_source_path = checkpoint_dir.path().join("source.db");
        let checkpoint_source =
            RedbMetaEngine::open(&checkpoint_source_path).expect("open checkpoint source");
        checkpoint_source
            .init_root(0, 0)
            .expect("initialize checkpoint source");
        let checkpoint = checkpoint_source
            .export_serving_checkpoint_bytes()
            .expect("encode serving checkpoint");
        drop(checkpoint_source);

        let db_path =
            create_local_snapshot("discovered", &meta_dir, test_discovered_state(checkpoint))
                .expect("install discovered checkpoint");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode(&client.path().join("meta")), 0o700);
            assert_eq!(mode(&meta_dir), 0o700);
            assert_eq!(mode(&db_path), 0o600);
        }

        let engine = RedbMetaEngine::open(&db_path).expect("open installed local database");
        assert_eq!(
            engine
                .get_counter("pgLastAppliedBatchVersion")
                .expect("read replay cursor"),
            42
        );
        assert_eq!(
            engine
                .get_counter("pgLastAppliedNamespaceBatchVersion")
                .expect("read namespace replay cursor"),
            42
        );
        assert_eq!(
            engine
                .get_counter("pgFreshClientPending")
                .expect("read fresh-client marker"),
            1
        );
        assert!(engine.get_attr(studiofs_meta::ROOT_INO).is_ok());
        assert_eq!(
            std::fs::read_dir(&meta_dir)
                .expect("read metadata directory")
                .count(),
            1,
            "successful discovery must leave only the active database in metadata directory"
        );
    }

    #[test]
    fn discover_maps_active_database_install_race_to_domain_error() {
        let dir = tempfile::tempdir().expect("create metadata directory");
        let staged_path = dir.path().join("staged.db");
        let active_path = dir.path().join("discovered.db");
        std::fs::write(&staged_path, b"staged").expect("create staged database");
        std::fs::write(&active_path, b"active").expect("create active database");

        let error = install_staged_database(&staged_path, &active_path)
            .expect_err("existing active database must reject installation");

        assert!(
            matches!(error, DiscoveryError::Message(message) if message.contains("already exists"))
        );
    }

    #[test]
    fn discover_failure_does_not_install_partial_active_database() {
        let meta_dir = tempfile::tempdir().expect("create metadata directory");

        let error = create_local_snapshot(
            "discovered",
            meta_dir.path(),
            test_discovered_state(b"invalid checkpoint".to_vec()),
        )
        .expect_err("invalid checkpoint must fail discovery");

        assert!(matches!(error, DiscoveryError::Meta(_)));
        assert!(!meta_dir.path().join("discovered.db").exists());
        assert_eq!(
            std::fs::read_dir(meta_dir.path())
                .expect("read metadata directory")
                .count(),
            0,
            "failed discovery must clean its temporary database"
        );
    }

    #[test]
    fn discover_rejects_checkpoint_without_root() {
        let meta_dir = tempfile::tempdir().expect("create metadata directory");
        let checkpoint_dir = tempfile::tempdir().expect("create checkpoint source directory");
        let checkpoint_source_path = checkpoint_dir.path().join("source.db");
        let checkpoint_source =
            RedbMetaEngine::open(&checkpoint_source_path).expect("open empty checkpoint source");
        let checkpoint = checkpoint_source
            .export_serving_checkpoint_bytes()
            .expect("encode empty serving checkpoint");
        drop(checkpoint_source);

        let error = create_local_snapshot(
            "discovered",
            meta_dir.path(),
            test_discovered_state(checkpoint),
        )
        .expect_err("checkpoint without root must fail discovery");

        assert!(matches!(error, DiscoveryError::Meta(_)));
        assert!(!meta_dir.path().join("discovered.db").exists());
    }

    #[test]
    fn discover_rejects_negative_checkpoint_before_touching_metadata_directory() {
        let meta_file = tempfile::NamedTempFile::new().expect("create metadata file");
        let mut state = test_discovered_state(Vec::new());
        state.checkpoint_version = -1;

        let error = create_local_snapshot("discovered", meta_file.path(), state)
            .expect_err("negative checkpoint version must fail before disk I/O");

        assert!(matches!(
            error,
            DiscoveryError::Message(message)
                if message == "discovered checkpoint version must not be negative"
        ));
    }

    #[test]
    fn discover_refuses_existing_active_database() {
        let meta_dir = tempfile::tempdir().expect("create metadata directory");
        let active_db_path = meta_dir.path().join("discovered.db");
        std::fs::write(&active_db_path, b"keep this database")
            .expect("create existing active database");

        let error = create_local_snapshot(
            "discovered",
            meta_dir.path(),
            test_discovered_state(Vec::new()),
        )
        .expect_err("existing active database must be preserved");

        assert!(
            matches!(error, DiscoveryError::Message(message) if message.contains("already exists"))
        );
        assert_eq!(
            std::fs::read(&active_db_path).expect("read existing active database"),
            b"keep this database"
        );
        assert_eq!(
            std::fs::read_dir(meta_dir.path())
                .expect("read metadata directory")
                .count(),
            1,
            "existing active database must not create staging files"
        );
    }

    #[test]
    fn discover_refuses_existing_active_database_before_remote_work() {
        let meta_dir = tempfile::tempdir().expect("create metadata directory");
        std::fs::write(meta_dir.path().join("discovered.db"), b"keep this database")
            .expect("create existing active database");

        let error = run("discovered", "", meta_dir.path())
            .expect_err("existing active database must fail before PostgreSQL access");

        assert!(
            matches!(error, DiscoveryError::Message(message) if message.contains("already exists"))
        );
    }

    fn remote_format_bytes(metadata: MetadataConfig) -> Vec<u8> {
        let mut format_info = test_discovered_state(Vec::new()).format_info;
        format_info.metadata = metadata;
        serde_json::to_vec(&format_info).expect("encode remote format")
    }

    fn redis_metadata(url: &str, volume_id: i64, key_prefix: &str) -> MetadataConfig {
        MetadataConfig {
            backend: MetadataBackend::RedisCompatible,
            remote: None,
            postgres: None,
            redis: Some(studiofs_meta::schema::RedisConfig {
                url: url.to_owned(),
                volume_id,
                key_prefix: key_prefix.to_owned(),
            }),
        }
    }

    #[test]
    fn discover_binds_redis_remote_format_to_local_redis_binding() {
        let remote = remote_format_bytes(redis_metadata(
            "rediss://remote:secret@remote-host:6379",
            7,
            "sfs:v1",
        ));

        let format = bind_discovered_format(&remote, "rediss://me:pw@local-host:6379", 7)
            .expect("bind redis format");

        assert_eq!(format.metadata.backend, MetadataBackend::RedisCompatible);
        assert!(format.metadata.postgres.is_none());
        let redis = format.metadata.redis.expect("redis binding");
        assert_eq!(redis.url, "rediss://me:pw@local-host:6379");
        assert_eq!(redis.volume_id, 7);
        assert_eq!(redis.key_prefix, "sfs:v1");
    }

    #[test]
    fn discover_persists_redis_local_format_and_checkpoint() {
        let checkpoint_dir = tempfile::tempdir().expect("create checkpoint source directory");
        let checkpoint_source =
            RedbMetaEngine::open(checkpoint_dir.path().join("source.db")).expect("open source");
        checkpoint_source.init_root(0, 0).expect("init root");
        let checkpoint = checkpoint_source
            .export_serving_checkpoint_bytes()
            .expect("encode serving checkpoint");
        drop(checkpoint_source);
        let remote = remote_format_bytes(redis_metadata("redis://remote-host:6379", 7, "sfs:v1"));
        let format_info = bind_discovered_format(&remote, "redis://me@local-host:6379", 7)
            .expect("bind redis format");
        let state = DiscoveredState {
            volume_id: 7,
            checkpoint_version: 42,
            serving_checkpoint: checkpoint,
            format_info,
        };
        let meta_dir = tempfile::tempdir().expect("create metadata directory");

        let db_path =
            create_local_snapshot("discovered", meta_dir.path(), state).expect("install redis");

        let stored =
            RedbMetaEngine::read_format_info_readonly(&db_path).expect("read local format");
        assert_eq!(stored.metadata.backend, MetadataBackend::RedisCompatible);
        assert_eq!(stored.metadata.shared_volume_id(), Some(7));
        let redis = stored.metadata.redis.expect("stored redis binding");
        assert_eq!(redis.url, "redis://me@local-host:6379");
        assert_eq!(redis.key_prefix, "sfs:v1");
    }

    #[test]
    fn discover_rejects_redis_binding_that_mismatches_remote() {
        let wrong_volume = remote_format_bytes(redis_metadata("redis://remote:6379", 8, "sfs:v1"));
        let wrong_prefix =
            remote_format_bytes(redis_metadata("redis://remote:6379", 7, "other:v1"));
        let wrong_scheme = remote_format_bytes(redis_metadata("redis://remote:6379", 7, "sfs:v1"));

        assert!(bind_discovered_format(&wrong_volume, "redis://local:6379", 7).is_err());
        assert!(bind_discovered_format(&wrong_prefix, "redis://local:6379", 7).is_err());
        assert!(
            bind_discovered_format(&wrong_scheme, "postgres://local/studiofs", 7).is_err(),
            "a redis remote format must never bind to a postgres DSN"
        );
    }

    #[test]
    fn discover_binds_postgres_remote_format_unchanged() {
        let mut metadata = redis_metadata("unused", 7, "sfs:v1");
        metadata.backend = MetadataBackend::Postgres;
        metadata.redis = None;
        metadata.postgres = Some(PostgresConfig {
            url: "postgres://remote@host/studiofs".to_owned(),
            volume_id: 7,
        });
        let remote = remote_format_bytes(metadata);

        let format = bind_discovered_format(&remote, "postgres://me@local/studiofs", 7)
            .expect("bind postgres format");

        assert_eq!(format.metadata.backend, MetadataBackend::Postgres);
        assert!(format.metadata.redis.is_none());
        assert_eq!(
            format.metadata.postgres.expect("pg binding").url,
            "postgres://me@local/studiofs"
        );
    }

    #[cfg(unix)]
    #[test]
    fn metadata_directory_sync_is_best_effort() {
        let dir = tempfile::tempdir().expect("create metadata directory");
        let missing_directory = dir.path().join("missing");

        sync_metadata_directory(&missing_directory);
    }

    #[cfg(unix)]
    #[test]
    fn discover_refuses_dangling_active_database_symlink() {
        use std::os::unix::fs::symlink;

        let meta_dir = tempfile::tempdir().expect("create metadata directory");
        let active_db_path = meta_dir.path().join("discovered.db");
        symlink("missing.db", &active_db_path).expect("create dangling active symlink");

        let error = create_local_snapshot(
            "discovered",
            meta_dir.path(),
            test_discovered_state(Vec::new()),
        )
        .expect_err("dangling active database symlink must be preserved");

        assert!(
            matches!(error, DiscoveryError::Message(message) if message.contains("already exists"))
        );
        assert!(std::fs::symlink_metadata(active_db_path).is_ok());
    }

    #[cfg(windows)]
    #[test]
    fn hard_link_unsupported_recognizes_uncategorized_win32_errors() {
        assert!(is_hard_link_unsupported(
            &std::io::Error::from_raw_os_error(1)
        ));
        assert!(is_hard_link_unsupported(
            &std::io::Error::from_raw_os_error(50)
        ));
    }

    #[cfg(unix)]
    #[test]
    fn hard_link_unsupported_recognizes_eperm() {
        assert!(is_hard_link_unsupported(
            &std::io::Error::from_raw_os_error(libc::EPERM,)
        ));
    }
}
