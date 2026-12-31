//! `studiofs mount` — mount a filesystem volume.

use super::MountCommand;
use super::backend::{BackendLaunch, MountBackend, default_mount_backend};
use crate::cli::runtime_tuning::PublicRuntimeTuningArgs;
use crate::cli::{WRITE_PATH_OBSERVABILITY_FILE, dashboard, snapshot};
use crate::cli::{mount_profile, mount_profile_types, settings, utils};
use crate::diagnostics::{
    DiagnosticsDataSource, LiveMountDiagnosticsSource, LiveMountRuntimeFingerprint,
    LocalDiagnosticsHost, RuntimeProfilingBackend,
};
use crate::tray;
use anyhow::Context;
use jiff::Timestamp;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
#[cfg(test)]
use std::sync::{Mutex as StdMutex, OnceLock, Weak};
use std::thread::JoinHandle;
use std::time::Duration;
#[cfg(test)]
use studiofs_cache::runtime::LocalPayloadLayout;
use studiofs_cache::{
    DEFAULT_MEMORY_CACHE_SIZE, PreparedLocalPayloadRuntime, prepare_local_payload_runtime,
};
use studiofs_data::{DataStoreConfig, normalize_s3_endpoint_transport};
use studiofs_meta::engine::{PgSyncLifecycle, PgSyncStatus};
use studiofs_meta::snapshot::SnapshotId;
use studiofs_meta::{
    FormatInfo, MetaEngine, MetaFormat, MetaOpenOptions, MountAccess, open_meta_engine_for_mount,
};
#[cfg(test)]
use studiofs_vfs::VfsConfig;
use studiofs_vfs::{
    SnapshotMount, SnapshotMountConfig, SnapshotMountSession, StudioVfs, SystemSnapshotClock,
    VfsConfigRaw, VfsConfigValidated, VfsMeta, into_vfs_meta, parse_size_bytes,
};
use sysinfo::System;
use tokio::runtime::Runtime;
use tracing::{debug, info, warn};

const WRITE_PATH_OBSERVABILITY_INTERVAL: Duration = Duration::from_secs(1);
const DAEMON_RECORD_PUBLISH_TIMEOUT: Duration = Duration::from_secs(60);
const DAEMON_RECORD_PUBLISH_POLL_INTERVAL: Duration = Duration::from_millis(50);
/// After the daemon attaches, wait this long for startup sync to grant write
/// authority (`live`) or settle as `degraded` before `--detach` returns.
const DAEMON_WRITE_AUTHORITY_TIMEOUT: Duration = Duration::from_secs(10);
const MOUNT_STATUS_POLL_INTERVAL: Duration = Duration::from_millis(100);
// StudioVfs::shutdown bounds each admission wait at two seconds; five attempts cap this at ten.
const MOUNT_VFS_SHUTDOWN_ADMISSION_MAX_ATTEMPTS: usize = 5;
const E2E_DISABLE_METADATA_BACKGROUND_POLL_ENV: &str =
    "STUDIOFS_E2E_DISABLE_METADATA_BACKGROUND_POLL";

#[cfg(all(test, target_os = "macos"))]
// CLI signal dispositions are process-global; serialize test launches that own them.
static MOUNT_LAUNCH_TEST_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

type MountProfileFinish = Box<dyn FnMut()>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MountLaunchMode {
    Foreground,
    Daemon,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ResolvedMountRuntimeSettings {
    mount_point: String,
    cache_dir: Option<PathBuf>,
    cache_size: String,
}

#[derive(Debug)]
struct ResolvedMountConfig {
    vfs_config: VfsConfigValidated,
}

struct MountRequest {
    command: MountCommand,
    settings_config: settings::StudioFsConfig,
}

#[derive(Debug)]
struct MountPlan {
    command: MountCommand,
    actual_mount_path: String,
    base_cache_path: PathBuf,
    cache_size: String,
    vfs_config: VfsConfigValidated,
    run_in_foreground: bool,
    launch_mode: MountLaunchMode,
    read_only_mount: bool,
    allow_other_mount: bool,
}

#[derive(Debug)]
struct PreparedVolumeCacheRuntime {
    cache_path: PathBuf,
    cache_path_str: String,
    cache_runtime: PreparedLocalPayloadRuntime,
}

struct PreparedMount {
    plan: MountPlan,
    format_info: Option<FormatInfo>,
    foreground: Option<PreparedForegroundRuntime>,
    mount_lock: Option<utils::MountLockGuard>,
    on_attached: Vec<AttachedHook>,
}

/// Runs on the thread that serves the mount, so it must not block. The channel
/// disconnects when the backend returns.
type AttachedHook = Box<dyn FnOnce(mpsc::Receiver<()>) + Send>;

pub(crate) struct MountSession {
    prepared: PreparedMount,
}

struct PreparedForegroundRuntime {
    _snapshot_access: Option<studiofs_meta::SnapshotAccessMonitor>,
    access: Arc<MountAccess>,
    cache_path: PathBuf,
    cache_path_str: String,
    backend: Box<dyn MountBackend>,
    vfs: Arc<StudioVfs>,
    runtime: Runtime,
    diagnostics_source: Arc<dyn DiagnosticsDataSource>,
    profiling_backend: Arc<dyn RuntimeProfilingBackend>,
    profiling: Option<MountProfileFinish>,
    write_path_observability_publisher: WritePathObservabilityPublisher,
    snapshot_mount: Option<Arc<SnapshotMount>>,
}

enum MountSource {
    Live {
        source_meta: Arc<dyn MetaEngine>,
        meta: Arc<dyn VfsMeta>,
    },
    Snapshot {
        engine: Arc<
            dyn studiofs_meta::shared_metadata::lifecycle::snapshot_policy::RemoteSnapshotBackend,
        >,
        context: studiofs_meta::snapshot::SnapshotVolumeContext,
    },
}

struct OpenedLiveMountMeta {
    access: Arc<MountAccess>,
    source_meta: Arc<dyn MetaEngine>,
    runtime_meta: Arc<dyn VfsMeta>,
    format_info: FormatInfo,
}

struct MountMetaSession {
    access: Arc<MountAccess>,
    source: MountSource,
    format_info: FormatInfo,
    read_only_mount: bool,
}

#[derive(Clone, PartialEq, Eq)]
struct DaemonSpawnPlan {
    current_exe: PathBuf,
    args: Vec<String>,
    log_stem: String,
    log_path: PathBuf,
    mount_point: String,
    mount_point_env_key: &'static str,
}

#[derive(Default)]
struct PublisherStop {
    requested: Mutex<bool>,
    wake: parking_lot::Condvar,
}

struct WritePathObservabilityPublisher {
    stop: Arc<PublisherStop>,
    handle: Option<JoinHandle<()>>,
}

impl WritePathObservabilityPublisher {
    fn new(vfs: Arc<StudioVfs>, output_path: PathBuf) -> Self {
        let stop = Arc::new(PublisherStop::default());
        let stop_for_thread = stop.clone();
        let output_path_for_thread = output_path.clone();
        let handle = std::thread::Builder::new()
            .name("studiofs-write-path-observability".to_string())
            .spawn(move || {
                Self::run(
                    &stop_for_thread,
                    || {
                        if let Err(error) =
                            persist_mount_path_snapshot(&vfs, &output_path_for_thread)
                        {
                            warn!(
                                path = %output_path_for_thread.display(),
                                error = %error,
                                "failed to persist write-path observability snapshot"
                            );
                        }
                    },
                    || WRITE_PATH_OBSERVABILITY_INTERVAL,
                );
            });

        match handle {
            Ok(handle) => Self {
                stop,
                handle: Some(handle),
            },
            Err(error) => {
                warn!(
                    path = %output_path.display(),
                    error = %error,
                    "failed to spawn write-path observability publisher thread"
                );
                Self { stop, handle: None }
            }
        }
    }

    fn run(stop: &PublisherStop, mut publish: impl FnMut(), interval: impl Fn() -> Duration) {
        loop {
            publish();
            let mut requested = stop.requested.lock();
            if *requested {
                break;
            }
            // As before, stopping during idle publishes once more before drain.
            // A stop during publication lets that in-flight sample finish.
            stop.wake.wait_for(&mut requested, interval());
        }
    }

    fn stop_and_join(&mut self) {
        *self.stop.requested.lock() = true;
        self.stop.wake.notify_one();
        if let Some(handle) = self.handle.take()
            && handle.join().is_err()
        {
            warn!("write-path observability publisher thread panicked");
        }
    }
}

impl Drop for WritePathObservabilityPublisher {
    fn drop(&mut self) {
        self.stop_and_join();
    }
}

fn persist_mount_path_snapshot(vfs: &StudioVfs, output_path: &Path) -> std::io::Result<()> {
    if let Some(parent) = output_path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    let mut snapshot = vfs.write_path_observability_snapshot();
    snapshot.allocator = Some(crate::allocator_telemetry::snapshot());
    let payload = serde_json::to_vec(&snapshot)
        .map_err(|error| std::io::Error::other(format!("serialize metrics failed: {error}")))?;
    let tmp_path = output_path.with_extension("json.tmp");
    std::fs::write(&tmp_path, payload)?;
    if output_path.exists() {
        let _ = std::fs::remove_file(output_path);
    }
    std::fs::rename(tmp_path, output_path)?;
    Ok(())
}

/// Initial local-cache budget used to size the mount-time cache directory.
/// Capped at 25 % of total RAM so low-memory machines don't overshoot.
fn initial_cache_bytes() -> u64 {
    const DEFAULT_INITIAL_CACHE_CAP_BYTES: u64 = DEFAULT_MEMORY_CACHE_SIZE * 2;
    let total_ram = System::new().map_or(0, |mut sys| {
        sys.refresh_memory();
        sys.total_memory()
    });
    if total_ram == 0 {
        // Fall back to a sane default if sysinfo fails to report total memory.
        return DEFAULT_INITIAL_CACHE_CAP_BYTES;
    }
    let quarter_ram = total_ram / 4;
    quarter_ram.min(DEFAULT_INITIAL_CACHE_CAP_BYTES)
}

fn parse_positive_size_arg(raw: &str) -> anyhow::Result<u64> {
    parse_size_bytes(raw)
        .filter(|&bytes| bytes > 0)
        .ok_or_else(|| anyhow::anyhow!("invalid size '{}' (must be > 0)", raw))
}

fn resolve_mount_path(name: &str, mount_point: &str) -> PathBuf {
    let mount_path = Path::new(mount_point);
    #[cfg(windows)]
    if utils::is_drive_root(mount_point) {
        return mount_path.to_path_buf();
    }

    if mount_path.ends_with(name) {
        mount_path.to_path_buf()
    } else {
        mount_path.join(name)
    }
}

#[cfg(windows)]
fn normalize_windows_mount_path(path: &str) -> String {
    utils::normalize_mount_point(path)
}

fn parse_env_usize_with<F>(read_var: &F, key: &str) -> Option<usize>
where
    F: Fn(&str) -> Result<String, std::env::VarError>,
{
    read_var(key)
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|v| *v > 0)
}

fn parse_env_u32_with<F>(read_var: &F, key: &str) -> Option<u32>
where
    F: Fn(&str) -> Result<String, std::env::VarError>,
{
    parse_env_usize_with(read_var, key).and_then(|value| u32::try_from(value).ok())
}

fn parse_env_u64_with<F>(read_var: &F, key: &str) -> Option<u64>
where
    F: Fn(&str) -> Result<String, std::env::VarError>,
{
    read_var(key)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|v| *v > 0)
}

fn parse_env_u64_any_with<F>(read_var: &F, key: &str) -> Option<u64>
where
    F: Fn(&str) -> Result<String, std::env::VarError>,
{
    read_var(key).ok().and_then(|v| v.parse::<u64>().ok())
}

fn parse_env_size_bytes_with<F>(read_var: &F, key: &str) -> Option<usize>
where
    F: Fn(&str) -> Result<String, std::env::VarError>,
{
    read_var(key)
        .ok()
        .and_then(|value| parse_size_bytes(&value))
        .and_then(|bytes| usize::try_from(bytes).ok())
}

fn parse_env_f64_with<F>(read_var: &F, key: &str) -> Option<f64>
where
    F: Fn(&str) -> Result<String, std::env::VarError>,
{
    read_var(key)
        .ok()
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|v| *v > 0.0)
}

fn validate_endpoint_override(endpoint: Option<&str>) -> anyhow::Result<()> {
    let Some(ep) = endpoint else {
        return Ok(());
    };

    normalize_s3_endpoint_transport(ep)?;
    Ok(())
}

fn build_mount_config_from_raw(
    vfs_config_raw: VfsConfigRaw,
    principal: Option<&str>,
    runtime_tuning: &PublicRuntimeTuningArgs,
) -> anyhow::Result<ResolvedMountConfig> {
    build_mount_config_with(vfs_config_raw, principal, runtime_tuning, overlay_vfs_env)
}

fn build_mount_config_with<F>(
    vfs_config_raw: VfsConfigRaw,
    principal: Option<&str>,
    runtime_tuning: &PublicRuntimeTuningArgs,
    overlay_config: F,
) -> anyhow::Result<ResolvedMountConfig>
where
    F: FnOnce(VfsConfigRaw) -> VfsConfigRaw,
{
    let mut vfs_config_raw = overlay_config(vfs_config_raw);
    if let Some(principal) = principal {
        vfs_config_raw.principal = Some(principal.to_string());
    }
    runtime_tuning.apply_to_vfs_config(&mut vfs_config_raw)?;
    strip_removed_public_mount_surface(&mut vfs_config_raw);

    let vfs_config = vfs_config_raw
        .validate()
        .map_err(|e| anyhow::anyhow!("invalid VFS config: {e}"))?;

    Ok(ResolvedMountConfig { vfs_config })
}

fn strip_removed_public_mount_surface(config: &mut VfsConfigRaw) {
    config.upload_delay_ms = None;
}

fn resolve_mount_launch_mode(detach: bool) -> MountLaunchMode {
    if detach {
        MountLaunchMode::Daemon
    } else {
        MountLaunchMode::Foreground
    }
}

fn non_empty_trimmed(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|value| !value.is_empty())
}

fn configured_mount_point_for_mount(config: &settings::StudioFsConfig) -> Option<&str> {
    #[cfg(not(windows))]
    {
        non_empty_trimmed(config.mount_point.as_deref())
    }

    #[cfg(windows)]
    {
        let _ = config;
        None
    }
}

fn validate_mount_point_for_mount(mount_point: &str) -> anyhow::Result<()> {
    #[cfg(windows)]
    if !utils::is_drive_root(mount_point) {
        anyhow::bail!(
            "Invalid mount point '{}': Windows requires a drive letter mount (for example `Z:`).",
            mount_point
        );
    }
    #[cfg(not(windows))]
    let _ = mount_point;

    Ok(())
}

fn resolve_mount_point_for_mount(
    config: &settings::StudioFsConfig,
    cli_mount_point: Option<&str>,
) -> anyhow::Result<String> {
    let mount_point = non_empty_trimmed(cli_mount_point)
        .or_else(|| configured_mount_point_for_mount(config))
        .map(str::to_string)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "No mount point provided.\n\
                 On Windows, you must pass a drive letter explicitly, for example `Z:`."
            )
        })?;
    validate_mount_point_for_mount(&mount_point)?;
    Ok(mount_point)
}

pub(in crate::cli) fn resolve_cache_dir_for_mount(
    config: &settings::StudioFsConfig,
    cli_cache_dir: Option<&Path>,
) -> Option<PathBuf> {
    cli_cache_dir
        .map(Path::to_path_buf)
        .or_else(|| non_empty_trimmed(config.cache_dir.as_deref()).map(PathBuf::from))
        .filter(|path| !path.as_os_str().is_empty())
}

fn resolve_cache_size_for_mount(
    config: &settings::StudioFsConfig,
    cli_cache_size: Option<&str>,
) -> String {
    non_empty_trimmed(cli_cache_size)
        .or_else(|| non_empty_trimmed(config.cache_size.as_deref()))
        .unwrap_or(settings::DEFAULT_CACHE_SIZE)
        .to_string()
}

fn resolve_allow_other_for_mount(
    config: &settings::StudioFsConfig,
    cli_allow_other: Option<bool>,
) -> bool {
    cli_allow_other.or(config.allow_other).unwrap_or(false)
}

/// Fail before spawning a daemon or touching metadata when `fusermount3`
/// would reject `allow_other`.
fn ensure_allow_other_permitted(allow_other: bool) -> anyhow::Result<()> {
    if !allow_other {
        return Ok(());
    }
    #[cfg(target_os = "linux")]
    studiofs_linux_fuse::check_allow_other_permitted()?;
    Ok(())
}

fn resolve_mount_runtime_settings(
    config: &settings::StudioFsConfig,
    cli_mount_point: Option<&str>,
    cli_cache_dir: Option<&Path>,
    cli_cache_size: Option<&str>,
) -> anyhow::Result<ResolvedMountRuntimeSettings> {
    Ok(ResolvedMountRuntimeSettings {
        mount_point: resolve_mount_point_for_mount(config, cli_mount_point)?,
        cache_dir: resolve_cache_dir_for_mount(config, cli_cache_dir),
        cache_size: resolve_cache_size_for_mount(config, cli_cache_size),
    })
}

impl MountPlan {
    fn resolve(request: MountRequest) -> anyhow::Result<Self> {
        let MountRequest {
            command,
            settings_config,
        } = request;
        let resolved_settings = resolve_mount_runtime_settings(
            &settings_config,
            command.mount_point.as_deref(),
            command.cache_dir.as_deref(),
            command.cache_size.as_deref(),
        )?;
        let allow_other_mount =
            resolve_allow_other_for_mount(&settings_config, command.allow_other);
        // A saved Linux default may be shared with other hosts; only an explicit flag warns.
        #[cfg(not(target_os = "linux"))]
        if command.allow_other == Some(true) {
            warn!("--allow-other only affects Linux mounts; ignoring it on this platform");
        }
        let ResolvedMountConfig { vfs_config } = build_mount_config_from_raw(
            settings_config.vfs,
            command.principal.as_deref(),
            &command.runtime_tuning,
        )?;

        validate_endpoint_override(command.endpoint.as_deref())?;
        let mount_point = resolve_runtime_mount_point(resolved_settings.mount_point);
        let actual_mount_path = prepare_mount_path(&command.name, &mount_point)?;

        Ok(Self {
            actual_mount_path,
            base_cache_path: resolved_settings
                .cache_dir
                .unwrap_or_else(|| command.meta_dir.join("cache")),
            cache_size: resolved_settings.cache_size,
            vfs_config,
            run_in_foreground: resolve_run_in_foreground(command.foreground, command.detach),
            launch_mode: resolve_mount_launch_mode(command.detach),
            read_only_mount: command.read_only,
            allow_other_mount,
            command,
        })
    }
}

fn resolve_run_in_foreground(foreground: bool, detach: bool) -> bool {
    foreground || !detach
}

fn resolve_runtime_mount_point(mount_point: String) -> String {
    #[cfg(windows)]
    {
        resolve_runtime_mount_point_env("STUDIOFS_DAEMON_MOUNT_POINT_INTERNAL", mount_point)
    }

    #[cfg(not(windows))]
    {
        resolve_runtime_mount_point_env("STUDIOFS_DAEMON_MOUNT_POINT", mount_point)
    }
}

fn resolve_runtime_mount_point_env(env_key: &str, mount_point: String) -> String {
    resolve_runtime_mount_point_or(env_key, mount_point, |env_key| std::env::var(env_key))
}

fn resolve_runtime_mount_point_or<F>(env_key: &str, mount_point: String, read_var: F) -> String
where
    F: FnOnce(&str) -> Result<String, std::env::VarError>,
{
    read_var(env_key).unwrap_or(mount_point)
}

fn validate_mount_point(mount_point: &str) -> anyhow::Result<()> {
    #[cfg(windows)]
    {
        if !utils::is_drive_root(mount_point) {
            anyhow::bail!(
                "Invalid mount point '{}': Windows mount is supported only on drive letters (for example `Z:`). Directory mount points are not supported.",
                mount_point
            );
        }
    }
    #[cfg(not(windows))]
    let _ = mount_point;

    Ok(())
}

fn prepare_mount_path(name: &str, mount_point: &str) -> anyhow::Result<String> {
    validate_mount_point(mount_point)?;

    let mut actual_mount_path = resolve_mount_path(name, mount_point)
        .to_string_lossy()
        .into_owned();
    #[cfg(windows)]
    let is_drive_root = utils::is_drive_root(&actual_mount_path);

    #[cfg(not(windows))]
    let is_drive_root = false;

    if !is_drive_root && let Err(err) = std::fs::create_dir_all(&actual_mount_path) {
        #[cfg(target_os = "macos")]
        if matches!(
            err.kind(),
            std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::AlreadyExists
        ) && actual_mount_path.contains("/Volumes")
        {
            anyhow::bail!(
                "Failed to create mount point '{}'. You can grant mount access with:\n  sudo mkdir -p '{}'\n  sudo chown $(id -un):$(id -gn) '{}'",
                actual_mount_path,
                actual_mount_path,
                actual_mount_path
            );
        }

        return Err(err.into());
    }

    #[cfg(not(windows))]
    {
        if let Ok(abs_path) = std::fs::canonicalize(&actual_mount_path) {
            actual_mount_path = abs_path.to_string_lossy().into_owned();
        }
    }

    #[cfg(windows)]
    if !is_drive_root && let Ok(abs_path) = std::fs::canonicalize(&actual_mount_path) {
        actual_mount_path = normalize_windows_mount_path(&abs_path.to_string_lossy());
    }

    #[cfg(windows)]
    if !is_drive_root {
        let mut entries = std::fs::read_dir(&actual_mount_path)?;
        if entries.next().is_some() {
            anyhow::bail!(
                "Mount point '{}' must be empty to mount a volume.",
                actual_mount_path
            );
        }
    }

    Ok(actual_mount_path)
}

fn build_mount_profile_finish(
    profile: Option<mount_profile_types::MountProfileMode>,
    name: &str,
    cache_path: &Path,
    run_in_foreground: bool,
) -> Option<MountProfileFinish> {
    let mount_mode = if run_in_foreground {
        "foreground"
    } else {
        "daemon"
    };

    #[cfg(windows)]
    let platform = "windows";
    #[cfg(target_os = "macos")]
    let platform = "macos";
    #[cfg(all(unix, not(target_os = "macos")))]
    let platform = "linux";

    #[cfg(windows)]
    let bridge = "winfsp";
    #[cfg(unix)]
    let bridge = "fuse";

    let profiling = mount_profile::MountProfileSession::start(
        profile, name, platform, bridge, mount_mode, cache_path,
    );
    profiling.map(|profiling| {
        let mut profiling = Some(profiling);
        Box::new(move || {
            if let Some(profiling) = profiling.take() {
                profiling.finish();
            }
        }) as MountProfileFinish
    })
}

fn build_runtime_profiling_backend(
    name: &str,
    cache_path: &Path,
    run_in_foreground: bool,
) -> Arc<dyn RuntimeProfilingBackend> {
    let mount_mode = if run_in_foreground {
        "foreground"
    } else {
        "daemon"
    };

    #[cfg(windows)]
    let platform = "windows";
    #[cfg(target_os = "macos")]
    let platform = "macos";
    #[cfg(all(unix, not(target_os = "macos")))]
    let platform = "linux";

    #[cfg(windows)]
    let bridge = "winfsp";
    #[cfg(unix)]
    let bridge = "fuse";

    mount_profile::runtime_profiling_backend(name, platform, bridge, mount_mode, cache_path)
}

fn overlay_vfs_env(config: VfsConfigRaw) -> VfsConfigRaw {
    overlay_vfs_env_with(config, |key| std::env::var(key))
}

fn overlay_vfs_env_with<F>(mut config: VfsConfigRaw, read_var: F) -> VfsConfigRaw
where
    F: Fn(&str) -> Result<String, std::env::VarError>,
{
    macro_rules! set_usize {
        ($key:literal, $field:ident) => {
            if let Some(value) = parse_env_usize_with(&read_var, $key) {
                config.$field = Some(value);
            }
        };
    }
    macro_rules! set_u64 {
        ($key:literal, $field:ident) => {
            if let Some(value) = parse_env_u64_with(&read_var, $key) {
                config.$field = Some(value);
            }
        };
    }
    macro_rules! set_f64 {
        ($key:literal, $field:ident) => {
            if let Some(value) = parse_env_f64_with(&read_var, $key) {
                config.$field = Some(value);
            }
        };
    }
    macro_rules! set_size {
        ($key:literal, $field:ident) => {
            if let Ok(v) = read_var($key)
                && let Ok(bytes) = parse_positive_size_arg(&v)
                && let Ok(bytes) = usize::try_from(bytes)
            {
                config.$field = Some(bytes);
            }
        };
    }

    set_u64!(
        "STUDIOFS_METADATA_INVALIDATION_SYNC_INTERVAL_MS",
        metadata_invalidation_sync_interval_ms
    );
    set_u64!("STUDIOFS_READ_BUFFER_MB", read_buffer_mb);
    set_usize!("STUDIOFS_PREFETCH_CONCURRENCY", prefetch_concurrency);
    set_u64!("STUDIOFS_UPLOAD_LIMIT", upload_limit);
    set_u64!("STUDIOFS_DOWNLOAD_LIMIT", download_limit);
    if let Some(value) = parse_env_u32_with(&read_var, "STUDIOFS_READAHEAD_WIDTH") {
        config.readahead_width = Some(value);
    }
    if let Some(value) = parse_env_u32_with(&read_var, "STUDIOFS_READAHEAD_MIN_PREFETCH") {
        config.readahead_min_prefetch = Some(value);
    }
    // Zero is meaningful here: it disables RAM read-ahead.
    if let Some(value) =
        parse_env_size_bytes_with(&read_var, "STUDIOFS_SEQUENTIAL_RAM_READAHEAD_BYTES")
    {
        config.sequential_ram_readahead_bytes = Some(value);
    }
    if let Some(value) =
        parse_env_size_bytes_with(&read_var, "STUDIOFS_SEQUENTIAL_RAM_READAHEAD_SHARED_BYTES")
    {
        config.sequential_ram_readahead_shared_bytes = Some(value);
    }
    set_usize!("STUDIOFS_DIR_PREFETCH_MAX_BATCH", dir_prefetch_max_batch);
    set_usize!(
        "STUDIOFS_READDIR_ATTR_BATCH_CHUNK",
        readdir_attr_batch_chunk
    );
    set_usize!(
        "STUDIOFS_READDIR_ATTR_BATCH_MAX_INODES",
        readdir_attr_batch_max_inodes
    );
    set_usize!(
        "STUDIOFS_PREFETCH_FOREGROUND_RESERVE",
        prefetch_foreground_reserve
    );
    set_u64!(
        "STUDIOFS_PREFETCH_PAUSE_ON_NETERR_MS",
        prefetch_pause_on_neterr_ms
    );
    set_u64!("STUDIOFS_LOCK_TTL_SECS", lock_ttl_secs);
    set_u64!("STUDIOFS_LOCK_RETRY_BASE_MS", lock_retry_base_ms);
    set_u64!("STUDIOFS_LOCK_RETRY_MAX_MS", lock_retry_max_ms);
    set_size!("STUDIOFS_WRITER_PAGE_SIZE_BYTES", writer_page_size);
    set_size!("STUDIOFS_XATTR_MAX_BYTES", max_xattr_bytes);
    set_usize!("STUDIOFS_DENTRY_CACHE_CAPACITY", dentry_cache_capacity);
    set_size!("STUDIOFS_DENTRY_CACHE_BYTES", dentry_cache_bytes);
    set_usize!(
        "STUDIOFS_PATH_SHORTCUT_CACHE_CAPACITY",
        path_shortcut_cache_capacity
    );
    set_size!(
        "STUDIOFS_PATH_SHORTCUT_CACHE_BYTES",
        path_shortcut_cache_bytes
    );
    set_usize!(
        "STUDIOFS_ATTR_READ_CACHE_CAPACITY",
        attr_read_cache_capacity
    );
    set_size!("STUDIOFS_ATTR_READ_CACHE_BYTES", attr_read_cache_bytes);
    set_u64!("STUDIOFS_JANITOR_INTERVAL_SECS", janitor_interval_secs);
    if let Some(value) = parse_env_u64_any_with(&read_var, "STUDIOFS_JANITOR_SKIP_NEWER_SECS") {
        config.janitor_skip_newer_secs = Some(value);
    }
    set_u64!("STUDIOFS_JANITOR_MAX_DELETES", janitor_max_deletes);
    set_u64!(
        "STUDIOFS_UPLOAD_USER_IDLE_GRACE_MS",
        upload_user_idle_grace_ms
    );
    set_u64!("STUDIOFS_UPLOAD_REQUEUE_BASE_MS", upload_requeue_base_ms);
    set_u64!("STUDIOFS_UPLOAD_REQUEUE_MAX_MS", upload_requeue_max_ms);
    set_u64!(
        "STUDIOFS_UPLOAD_STATS_INTERVAL_SECS",
        upload_stats_interval_secs
    );
    set_u64!(
        "STUDIOFS_UPLOAD_FG_READ_LATENCY_TARGET_MS",
        upload_fg_read_latency_target_ms
    );
    set_u64!(
        "STUDIOFS_UPLOAD_FG_READ_LATENCY_WINDOW_MS",
        upload_fg_read_latency_window_ms
    );
    set_u64!(
        "STUDIOFS_UPLOAD_FG_READ_LATENCY_STICKY_WINDOWS",
        upload_fg_read_latency_sticky_windows
    );
    if let Some(value) = parse_env_u32_with(&read_var, "STUDIOFS_UPLOAD_MAX_ATTEMPTS") {
        config.upload_max_attempts = Some(value);
    }
    set_u64!(
        "STUDIOFS_UPLOAD_REQUEST_TIMEOUT_SECS",
        upload_request_timeout_secs
    );
    set_u64!("STUDIOFS_UPLOAD_RETRY_BASE_MS", upload_retry_base_ms);
    set_u64!("STUDIOFS_UPLOAD_RETRY_MAX_MS", upload_retry_max_ms);
    set_u64!(
        "STUDIOFS_SHUTDOWN_METADATA_FLUSH_TIMEOUT_SECS",
        shutdown_metadata_flush_timeout_secs
    );
    set_u64!(
        "STUDIOFS_PUBLISH_VISIBILITY_TIMEOUT_SECS",
        publish_visibility_timeout_secs
    );
    set_f64!("STUDIOFS_FETCH_INITIAL_WINDOW", fetch_initial_window);
    set_f64!("STUDIOFS_FETCH_MIN_WINDOW", fetch_min_window);
    set_f64!("STUDIOFS_FETCH_MAX_WINDOW", fetch_max_window);
    set_f64!("STUDIOFS_FETCH_INCREASE_STEP", fetch_increase_step);
    set_f64!("STUDIOFS_FETCH_DECREASE_FACTOR", fetch_decrease_factor);
    set_u64!(
        "STUDIOFS_FETCH_DECREASE_COOLDOWN_SECS",
        fetch_decrease_cooldown_secs
    );
    if let Some(value) = parse_env_u32_with(&read_var, "STUDIOFS_FETCH_MAX_ATTEMPTS") {
        config.fetch_max_attempts = Some(value);
    }
    if let Some(value) = parse_env_u32_with(&read_var, "STUDIOFS_PREFETCH_FETCH_MAX_ATTEMPTS") {
        config.prefetch_fetch_max_attempts = Some(value);
    }
    set_u64!(
        "STUDIOFS_FETCH_REQUEST_TIMEOUT_SECS",
        fetch_request_timeout_secs
    );
    set_u64!("STUDIOFS_FETCH_RETRY_BASE_MS", fetch_retry_base_ms);
    set_u64!("STUDIOFS_FETCH_RETRY_MAX_MS", fetch_retry_max_ms);
    set_usize!("STUDIOFS_FETCH_PREFETCH_RESERVE", fetch_prefetch_reserve);
    set_u64!(
        "STUDIOFS_FETCH_PREFETCH_ACQUIRE_WAIT_MS",
        fetch_prefetch_acquire_wait_ms
    );
    set_f64!("STUDIOFS_UPLOAD_INITIAL_WINDOW", upload_initial_window);
    set_f64!("STUDIOFS_UPLOAD_MIN_WINDOW", upload_min_window);
    set_f64!("STUDIOFS_UPLOAD_MAX_WINDOW", upload_max_window);
    set_f64!("STUDIOFS_UPLOAD_INCREASE_STEP", upload_increase_step);
    set_f64!("STUDIOFS_UPLOAD_DECREASE_FACTOR", upload_decrease_factor);
    set_u64!(
        "STUDIOFS_UPLOAD_DECREASE_COOLDOWN_SECS",
        upload_decrease_cooldown_secs
    );
    set_usize!("STUDIOFS_QOS_ACCEPT_SLOTS", qos_accept_slots);
    set_usize!("STUDIOFS_QOS_MATERIALIZE_SLOTS", qos_materialize_slots);
    set_usize!("STUDIOFS_QOS_COMMIT_SLOTS", qos_commit_slots);
    set_usize!("STUDIOFS_QOS_FETCH_SLOTS", qos_fetch_slots);
    if let Ok(principal) = read_var("STUDIOFS_PRINCIPAL") {
        let principal = principal.trim();
        if !principal.is_empty() {
            config.principal = Some(principal.to_string());
        }
    }
    if let Some(worker_count) = parse_env_usize_with(&read_var, "STUDIOFS_UPLOAD_WORKER_COUNT") {
        config.upload_worker_count = Some(worker_count);
    } else if let Some(max_spawned) = parse_env_usize_with(&read_var, "STUDIOFS_UPLOAD_MAX_SPAWNED")
    {
        config.upload_worker_count = Some(max_spawned);
    }
    if read_var("STUDIOFS_DISABLE_BACKGROUND_SLAB_FLUSH").is_ok() {
        config.disable_background_slab_flush = Some(true);
    }

    config
}

fn prepare_volume_cache_runtime(
    cache_dir: &Path,
    volume_uuid: &str,
) -> anyhow::Result<PreparedVolumeCacheRuntime> {
    let cache_path = cache_dir.join(volume_uuid);
    let layout = studiofs_cache::runtime::LocalPayloadLayout::from_cache_root(&cache_path);
    if let Err(error) =
        studiofs_cache::runtime::CacheIndex::check_mount_format(&layout.redb_index_path)
    {
        if matches!(error, studiofs_cache::runtime::CacheIndexError::UnsupportedFormat { expected, found } if found > expected)
        {
            anyhow::bail!(
                "upgrade_required: local_format_newer ({error}). Keep the cache and install a compatible StudioFS release"
            );
        }
        return Err(error.into());
    }
    let cache_runtime = prepare_local_payload_runtime(&cache_path).map_err(|source| {
        anyhow::anyhow!(
            "failed to prepare local payload runtime at '{}': {source}",
            cache_path.display()
        )
    })?;
    let cache_path_str = cache_path
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("invalid cache path"))?
        .to_string();
    Ok(PreparedVolumeCacheRuntime {
        cache_path,
        cache_path_str,
        cache_runtime,
    })
}

fn snapshot_mount_runtime_path(base_cache_path: &Path, owner: &str) -> PathBuf {
    base_cache_path
        .join("snapshot-v2")
        .join("mount-runtime")
        .join(owner)
}

fn shutdown_upload_drain_timeout() -> Duration {
    let secs = std::env::var("STUDIOFS_SHUTDOWN_UPLOAD_DRAIN_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    Duration::from_secs(secs)
}

fn runtime_shutdown_timeout() -> Duration {
    let secs = std::env::var("STUDIOFS_RUNTIME_SHUTDOWN_SECS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(5);
    Duration::from_secs(secs)
}

fn record_cleanup_error(
    first_error: &mut Option<anyhow::Error>,
    step: &str,
    result: anyhow::Result<()>,
) {
    let Err(error) = result else {
        return;
    };

    let error = error.context(format!("mount cleanup step '{step}' failed"));
    if first_error.is_none() {
        *first_error = Some(error);
    } else {
        warn!(error = ?error, "additional mount cleanup step failed");
    }
}

fn remove_snapshot_mount_runtime_dir(path: &Path) -> anyhow::Result<()> {
    match std::fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(anyhow::anyhow!(
            "failed to remove snapshot mount runtime directory '{}': {error}",
            path.display()
        )),
    }
}

struct SnapshotMountRuntimeDirGuard(Option<PathBuf>);

impl SnapshotMountRuntimeDirGuard {
    fn new(path: Option<PathBuf>) -> Self {
        Self(path)
    }

    fn disarm(&mut self) {
        self.0 = None;
    }
}

impl Drop for SnapshotMountRuntimeDirGuard {
    fn drop(&mut self) {
        let Some(path) = self.0.take() else {
            return;
        };

        if let Err(error) = remove_snapshot_mount_runtime_dir(&path) {
            warn!(
                error = ?error,
                "failed to remove snapshot mount runtime directory after preparation failure"
            );
        }
    }
}

fn run_snapshot_mount_shutdown(
    runtime: &Runtime,
    prepared: Arc<SnapshotMount>,
) -> anyhow::Result<()> {
    let runtime_handle = runtime.handle().clone();
    if tokio::runtime::Handle::try_current().is_ok() {
        let shutdown = std::thread::Builder::new()
            .name("snapshot-mount-lease-shutdown".to_string())
            .spawn(move || block_on_snapshot_mount_shutdown(runtime_handle, prepared))
            .map_err(|error| {
                anyhow::anyhow!("failed to spawn snapshot lease shutdown thread: {error}")
            })?;
        return shutdown.join().map_err(|_| {
            anyhow::anyhow!("snapshot lease shutdown thread panicked during unmount")
        })?;
    }

    block_on_snapshot_mount_shutdown(runtime_handle, prepared)
}

fn block_on_snapshot_mount_shutdown(
    runtime_handle: tokio::runtime::Handle,
    prepared: Arc<SnapshotMount>,
) -> anyhow::Result<()> {
    let mount = prepared;
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runtime_handle.block_on(async move {
            mount
                .release()
                .await
                .map_err(|error| anyhow::anyhow!("snapshot lease release failed: {error}"))
        })
    }));
    match result {
        Ok(result) => result,
        Err(_) => Err(anyhow::anyhow!(
            "snapshot lease shutdown panicked during unmount"
        )),
    }
}

fn finish_mount_result(
    mount_result: anyhow::Result<()>,
    cleanup_error: Option<anyhow::Error>,
) -> anyhow::Result<()> {
    match (mount_result, cleanup_error) {
        (Ok(()), None) => Ok(()),
        (Ok(()), Some(error)) => Err(error),
        (Err(error), None) => Err(error),
        (Err(error), Some(cleanup_error)) => {
            Err(error.context(format!("mount cleanup also failed: {cleanup_error:#}")))
        }
    }
}

/// Final log lines written after a clean unmount.
const UNMOUNT_FAREWELL_LINES: [&str; 2] = ["glory to Ukraine!", "glory to Heroes!"];

fn log_unmount_farewell() {
    for line in UNMOUNT_FAREWELL_LINES {
        tracing::info!("{line}");
    }
}

fn run_mount_vfs_shutdown(
    runtime: Runtime,
    vfs: Arc<StudioVfs>,
    upload_drain_timeout: Duration,
) -> anyhow::Result<(Runtime, anyhow::Result<()>)> {
    if tokio::runtime::Handle::try_current().is_ok() {
        let shutdown = std::thread::spawn(move || {
            block_on_mount_vfs_shutdown(runtime, vfs, upload_drain_timeout)
        });
        return shutdown.join().map_err(|_| {
            anyhow::anyhow!("mount VFS shutdown runtime thread panicked during unmount")
        });
    }

    Ok(block_on_mount_vfs_shutdown(
        runtime,
        vfs,
        upload_drain_timeout,
    ))
}

fn block_on_mount_vfs_shutdown(
    runtime: Runtime,
    vfs: Arc<StudioVfs>,
    upload_drain_timeout: Duration,
) -> (Runtime, anyhow::Result<()>) {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        retry_mount_vfs_shutdown(|| runtime.block_on(vfs.shutdown(upload_drain_timeout)))
    }));
    let result = match result {
        Ok(result) => result.map_err(|error| anyhow::anyhow!("mount VFS shutdown failed: {error}")),
        Err(_) => Err(anyhow::anyhow!(
            "mount VFS shutdown panicked during unmount"
        )),
    };
    (runtime, result)
}

fn retry_mount_vfs_shutdown(
    mut shutdown: impl FnMut() -> studiofs_vfs::VfsResult<()>,
) -> studiofs_vfs::VfsResult<()> {
    let mut attempts_left = MOUNT_VFS_SHUTDOWN_ADMISSION_MAX_ATTEMPTS;
    loop {
        match shutdown() {
            Err(error) if error.is_retryable_shutdown_admission_timeout() => {
                attempts_left -= 1;
                if attempts_left == 0 {
                    warn!(
                        error = %error,
                        max_attempts = MOUNT_VFS_SHUTDOWN_ADMISSION_MAX_ATTEMPTS,
                        "VFS shutdown admission wait retry limit reached"
                    );
                    return Err(error);
                }
                warn!(
                    error = %error,
                    retries_left = attempts_left,
                    "VFS shutdown waiting for admitted mutations; retrying"
                );
            }
            result => return result,
        }
    }
}

fn stop_mount_diagnostics_host(
    runtime: &Runtime,
    diagnostics_host: LocalDiagnosticsHost,
) -> anyhow::Result<()> {
    if tokio::runtime::Handle::try_current().is_ok() {
        let runtime_handle = runtime.handle().clone();
        let shutdown = std::thread::Builder::new()
            .name("mount-diagnostics-shutdown".to_string())
            .spawn(move || {
                runtime_handle.block_on(diagnostics_host.stop());
            })
            .map_err(|error| {
                anyhow::anyhow!("failed to spawn mount diagnostics shutdown thread: {error}")
            })?;
        return shutdown.join().map_err(|_| {
            anyhow::anyhow!("mount diagnostics shutdown thread panicked during unmount")
        });
    }

    runtime.block_on(diagnostics_host.stop());
    Ok(())
}

fn shutdown_mount_runtime(
    runtime: Runtime,
    runtime_shutdown_timeout: Duration,
) -> anyhow::Result<()> {
    runtime_shutdown_boundary_for_test();
    if tokio::runtime::Handle::try_current().is_ok() {
        let shutdown = std::thread::spawn(move || {
            runtime.shutdown_timeout(runtime_shutdown_timeout);
        });
        return shutdown
            .join()
            .map_err(|_| anyhow::anyhow!("mount runtime shutdown thread panicked during unmount"));
    }

    runtime.shutdown_timeout(runtime_shutdown_timeout);
    Ok(())
}

#[cfg(test)]
fn observed_runtime_shutdown_vfs_for_test() -> &'static StdMutex<(Option<Weak<StudioVfs>>, bool)> {
    static OBSERVED: OnceLock<StdMutex<(Option<Weak<StudioVfs>>, bool)>> = OnceLock::new();
    OBSERVED.get_or_init(|| StdMutex::new((None, false)))
}

#[cfg(test)]
fn observe_runtime_shutdown_vfs_for_test(vfs: &Arc<StudioVfs>) {
    let mut observed = observed_runtime_shutdown_vfs_for_test()
        .lock()
        .expect("lock observed runtime-shutdown vfs");
    *observed = (Some(Arc::downgrade(vfs)), false);
}

#[cfg(test)]
fn runtime_shutdown_observed_vfs_was_released_for_test() -> bool {
    observed_runtime_shutdown_vfs_for_test()
        .lock()
        .expect("lock observed runtime-shutdown vfs")
        .1
}

#[cfg(test)]
fn runtime_shutdown_boundary_for_test() {
    let mut observed = observed_runtime_shutdown_vfs_for_test()
        .lock()
        .expect("lock observed runtime-shutdown vfs");
    observed.1 = observed
        .0
        .as_ref()
        .is_some_and(|vfs| vfs.upgrade().is_none());
}

#[cfg(not(test))]
fn runtime_shutdown_boundary_for_test() {}

impl MountSession {
    pub(crate) fn prepare(command: MountCommand) -> anyhow::Result<Self> {
        Self::prepare_with_backend_factory(
            command,
            settings::load_studiofs_config()?,
            default_mount_backend,
        )
        .map(|session| session.once_attached(tray::keep_while_mounted))
        .map(|session| session.once_attached(dashboard::keep_while_mounted))
    }

    pub(crate) fn prepare_snapshot(command: MountCommand) -> anyhow::Result<Self> {
        if command.snapshot_id.is_none() {
            return Err(anyhow::anyhow!(
                "snapshot mount session requires a snapshot identifier"
            ));
        }
        Self::prepare_with_backend_factory(
            command,
            settings::load_studiofs_config()?,
            default_mount_backend,
        )
        // A snapshot accepts no changes, so the tray icon does not include it.
        .map(|session| session.once_attached(dashboard::keep_while_mounted))
    }

    fn prepare_with_backend_factory<Factory>(
        command: MountCommand,
        settings_config: settings::StudioFsConfig,
        backend_factory: Factory,
    ) -> anyhow::Result<Self>
    where
        Factory: FnOnce() -> Box<dyn MountBackend>,
    {
        let plan = MountPlan::resolve(MountRequest {
            command,
            settings_config,
        })?;
        let prepared = plan.prepare(backend_factory)?;
        Ok(Self { prepared })
    }

    fn once_attached(mut self, hook: fn(mpsc::Receiver<()>)) -> Self {
        self.prepared.on_attached.push(Box::new(hook));
        self
    }

    pub(crate) fn launch(self) -> anyhow::Result<()> {
        self.prepared.launch()
    }
}

impl MountPlan {
    fn prepare<Factory>(self, backend_factory: Factory) -> anyhow::Result<PreparedMount>
    where
        Factory: FnOnce() -> Box<dyn MountBackend>,
    {
        ensure_allow_other_permitted(self.allow_other_mount)?;
        if matches!(self.launch_mode, MountLaunchMode::Daemon) {
            guard_mount_pid_file(&self.actual_mount_path)?;
            return Ok(PreparedMount {
                plan: self,
                format_info: None,
                foreground: None,
                mount_lock: None,
                on_attached: Vec::new(),
            });
        }

        let mount_lock = acquire_mount_lock(&self.actual_mount_path)?;
        fn cleanup_failed_preparation(
            mount_lock: &utils::MountLockGuard,
            mount_point: &str,
            volume: &str,
            retain_record: bool,
            error: &anyhow::Error,
        ) {
            if retain_record {
                if let Err(error) = mount_lock.persist_record_state(
                    mount_point,
                    volume,
                    std::process::id(),
                    None,
                    utils::MountRecordStatus::Failed,
                    controller_failure_state(error),
                ) {
                    warn!(
                        error = ?error,
                        mount_point = %mount_point,
                        "failed to publish failed preparation mount record"
                    );
                }
            } else if let Err(error) = utils::remove_pid_file(mount_point) {
                warn!(
                    error = ?error,
                    mount_point = %mount_point,
                    "failed to remove foreground preparation mount record"
                );
            }
        }

        let retain_failed_record = should_retain_failed_mount_record(
            self.command.detach,
            std::env::var_os(daemon_mount_point_env_key()).is_some(),
        );

        mount_lock
            .persist_record_state(
                &self.actual_mount_path,
                &self.command.name,
                std::process::id(),
                None,
                utils::MountRecordStatus::Starting,
                None,
            )
            .with_context(|| {
                format!(
                    "failed to publish starting mount state for '{}'",
                    self.actual_mount_path
                )
            })?;

        let MountMetaSession {
            access,
            source,
            format_info,
            read_only_mount,
        } = match resolve_mount_source(&self.command) {
            Ok(session) => session,
            Err(error) => {
                cleanup_failed_preparation(
                    &mount_lock,
                    &self.actual_mount_path,
                    &self.command.name,
                    retain_failed_record,
                    &error,
                );
                return Err(error);
            }
        };
        debug_assert_eq!(self.read_only_mount, read_only_mount);

        let prepared_foreground = (|| -> anyhow::Result<PreparedForegroundRuntime> {
            let mut data_config = DataStoreConfig::from(&format_info);
            let credentials = studiofs_data::S3CredentialHolder::new(
                format_info.access_key.clone(),
                format_info.secret_key.clone(),
            );
            data_config.rotating_credentials = Some(credentials.clone());
            let observer: studiofs_meta::engine::SharedS3CredentialsObserver =
                Arc::new(move |key, secret| {
                    credentials.replace(key.to_owned(), secret.to_owned());
                });
            let snapshot_access = match &source {
                MountSource::Live { source_meta, .. } => {
                    source_meta.register_shared_s3_credentials_observer(observer);
                    None
                }
                MountSource::Snapshot { .. } => Some(studiofs_meta::SnapshotAccessMonitor::start(
                    format_info.clone(),
                    access.clone(),
                    observer,
                )?),
            };
            let memory_cache_budget_bytes = initial_cache_bytes();
            let snapshot_owner = self
                .command
                .snapshot_id
                .as_ref()
                .map(|_| format!("smount-{}-{}", std::process::id(), uuid::Uuid::new_v4()));
            let (cache_path, cache_path_str, cache_runtime) = if self.command.snapshot_id.is_some()
            {
                let cache_path = snapshot_mount_runtime_path(
                    &self.base_cache_path,
                    snapshot_owner
                        .as_deref()
                        .expect("snapshot owner is prepared"),
                );
                let cache_path_str = cache_path
                    .to_str()
                    .ok_or_else(|| anyhow::anyhow!("invalid cache path"))?
                    .to_string();
                (cache_path, cache_path_str, None)
            } else {
                let PreparedVolumeCacheRuntime {
                    cache_path,
                    cache_path_str,
                    cache_runtime,
                } = prepare_volume_cache_runtime(&self.base_cache_path, &format_info.uuid)?;
                (cache_path, cache_path_str, Some(cache_runtime))
            };
            let mut snapshot_runtime_dir_guard = SnapshotMountRuntimeDirGuard::new(
                self.command
                    .snapshot_id
                    .as_ref()
                    .map(|_| cache_path.clone()),
            );
            let cache_size_bytes = parse_positive_size_arg(&self.cache_size)?;
            let profiling = build_mount_profile_finish(
                self.command.profile,
                &self.command.name,
                &cache_path,
                self.run_in_foreground,
            );
            let profiling_backend = build_runtime_profiling_backend(
                &self.command.name,
                &cache_path,
                self.run_in_foreground,
            );
            let runtime = Runtime::new()
                .map_err(|error| anyhow::anyhow!("failed to create tokio runtime: {error}"))?;
            let _guard = runtime.enter();
            let marker_store = studiofs_data::DataStore::new(&data_config).map_err(|error| {
                anyhow::anyhow!("failed to init data store for volume marker check: {error}")
            })?;
            let compatible = matches!(&source, MountSource::Live { source_meta, .. }
                if source_meta.pg_sync_status().lifecycle == PgSyncLifecycle::ReadOnlyCompatible);
            runtime.block_on(verify_mount_volume_marker(
                &marker_store,
                &format_info,
                self.read_only_mount || compatible,
                &self.command.meta_dir,
                matches!(&source, MountSource::Live { .. }),
            ))?;
            if let MountSource::Live { source_meta, .. } = &source
                && !self.read_only_mount
                && !compatible
            {
                let root = cache_path.canonicalize()?;
                // A non-UTF-8 path records no match: cutover refuses, the mount does not.
                source_meta.record_payload_root(root.to_str().unwrap_or_default())?;
            }
            let backend = backend_factory();
            let diagnostics_runtime_fingerprint = LiveMountRuntimeFingerprint {
                bridge: backend.name().to_string(),
                cache_size: self.command.cache_size.clone(),
                endpoint_override: self.command.endpoint.clone(),
                snapshot_id: self.command.snapshot_id.as_ref().map(ToString::to_string),
                vfs_config: serde_json::to_value(self.vfs_config.as_ref())
                    .map_err(|error| anyhow::anyhow!("failed to serialize vfs config: {error}"))?,
            };
            let (vfs, snapshot_mount) = match source {
                MountSource::Snapshot { engine, context } => {
                    let snapshot_id = self
                        .command
                        .snapshot_id
                        .as_ref()
                        .expect("snapshot source requires id");
                    let data_store = Arc::new(
                        studiofs_data::DataStore::new(&data_config).map_err(|error| {
                            anyhow::anyhow!("failed to init snapshot data store: {error}")
                        })?,
                    );
                    let artifacts = studiofs_vfs::DataStoreSnapshotArtifactStore::new(
                        data_store,
                        context.clone(),
                    )
                    .map_err(|_| {
                        anyhow::anyhow!("invalid snapshot artifact store configuration")
                    })?;
                    let snapshot_session = SnapshotMountSession::new(
                        context,
                        engine.clone(),
                        Arc::new(artifacts),
                        engine,
                        Arc::new(SystemSnapshotClock),
                        SnapshotMountConfig::new(self.base_cache_path.clone()),
                    )
                    .map_err(|error| {
                        anyhow::anyhow!("failed to prepare snapshot mount: {error}")
                    })?;
                    if let Err(error) = runtime.block_on(snapshot_session.evict_idle_cache()) {
                        warn!(
                            error = %error,
                            "snapshot idle-cache cleanup failed before mount admission; continuing"
                        );
                    }
                    let owner = snapshot_owner.expect("snapshot owner is prepared");
                    let snapshot_mount = Arc::new(
                        runtime
                            .block_on(snapshot_session.mount(snapshot_id, owner))
                            .map_err(|error| {
                                anyhow::anyhow!("snapshot mount admission failed: {error}")
                            })?,
                    );
                    let vfs = match snapshot_mount.open_vfs(
                        &data_config,
                        &cache_path_str,
                        cache_size_bytes,
                        memory_cache_budget_bytes,
                        self.vfs_config.clone(),
                    ) {
                        Ok(vfs) => vfs,
                        Err(error) => {
                            let release = runtime.block_on(snapshot_mount.release());
                            if let Err(release_error) = release {
                                warn!(
                                    error = %release_error,
                                    "failed to release snapshot lease after VFS initialization failure"
                                );
                            }
                            return Err(anyhow::anyhow!("failed to init snapshot vfs: {error}"));
                        }
                    };
                    (vfs, Some(snapshot_mount))
                }
                MountSource::Live { meta, .. } => {
                    let vfs = StudioVfs::new_with_prepared_cache_runtime(
                        meta,
                        &data_config,
                        &cache_path_str,
                        cache_size_bytes,
                        memory_cache_budget_bytes,
                        self.vfs_config.clone(),
                        cache_runtime
                            .expect("live mount cache runtime is prepared for writable mounts"),
                    )
                    .map_err(|error| anyhow::anyhow!("failed to init vfs: {error}"))?;
                    (vfs, None)
                }
            };
            if let Err(error) = vfs.start() {
                drop(backend);
                let vfs_runtime =
                    run_mount_vfs_shutdown(runtime, vfs, shutdown_upload_drain_timeout());
                let runtime = match vfs_runtime {
                    Ok((runtime, result)) => {
                        if let Err(shutdown_error) = result {
                            warn!(
                                error = ?shutdown_error,
                                "failed to shut down VFS after startup failure"
                            );
                        }
                        Some(runtime)
                    }
                    Err(shutdown_error) => {
                        warn!(
                            error = ?shutdown_error,
                            "failed to run VFS shutdown after startup failure"
                        );
                        None
                    }
                };
                if let Some(snapshot_mount) = snapshot_mount {
                    if let Some(runtime) = runtime.as_ref() {
                        if let Err(release_error) =
                            run_snapshot_mount_shutdown(runtime, snapshot_mount)
                        {
                            warn!(
                                error = ?release_error,
                                "failed to release snapshot lease after VFS startup failure"
                            );
                        }
                    } else {
                        drop(snapshot_mount);
                        warn!(
                            "snapshot mount lease was left for durable expiry after VFS startup failure"
                        );
                    }
                }
                return Err(anyhow::anyhow!(
                    "failed to start vfs background workers: {error}"
                ));
            }
            runtime.block_on(vfs.wait_for_ignore_rules_bootstrap());
            let write_path_observability_publisher = WritePathObservabilityPublisher::new(
                vfs.clone(),
                cache_path.join(WRITE_PATH_OBSERVABILITY_FILE),
            );
            let diagnostics_source: Arc<dyn DiagnosticsDataSource> =
                Arc::new(LiveMountDiagnosticsSource::new(
                    &format_info,
                    &self.actual_mount_path,
                    &cache_path,
                    std::process::id(),
                    self.read_only_mount,
                    diagnostics_runtime_fingerprint,
                    vfs.clone(),
                ));

            snapshot_runtime_dir_guard.disarm();
            Ok(PreparedForegroundRuntime {
                _snapshot_access: snapshot_access,
                access,
                cache_path,
                cache_path_str,
                backend,
                vfs,
                runtime,
                diagnostics_source,
                profiling_backend,
                profiling,
                write_path_observability_publisher,
                snapshot_mount,
            })
        })();

        match prepared_foreground {
            Ok(foreground) => Ok(PreparedMount {
                plan: self,
                format_info: Some(format_info),
                foreground: Some(foreground),
                mount_lock: Some(mount_lock),
                on_attached: Vec::new(),
            }),
            Err(error) => {
                cleanup_failed_preparation(
                    &mount_lock,
                    &self.actual_mount_path,
                    &self.command.name,
                    retain_failed_record,
                    &error,
                );
                Err(error)
            }
        }
    }
}

impl PreparedMount {
    fn launch(mut self) -> anyhow::Result<()> {
        if matches!(self.plan.launch_mode, MountLaunchMode::Daemon) {
            let result = spawn_daemon(
                &self.plan.command.name,
                &self.plan.actual_mount_path,
                &self.plan.command.meta_dir,
                self.plan.command.read_only,
                self.plan.command.snapshot_id.is_some(),
            );
            drop(self.mount_lock.take());
            return result;
        }

        MountRuntimeGuard::new(self).launch()
    }

    fn print_ready(&self) -> anyhow::Result<()> {
        let format_info = self
            .format_info
            .as_ref()
            .context("foreground mount session is missing format metadata before launch")?;
        let foreground = self
            .foreground
            .as_ref()
            .context("foreground mount session is missing prepared runtime before launch")?;
        let cache_path_str = &foreground.cache_path_str;
        let backend_name = foreground.backend.name();
        for line in build_ready_banner_lines(ReadyBanner {
            requested_name: &self.plan.command.name,
            actual_mount_path: &self.plan.actual_mount_path,
            cache_size: &self.plan.cache_size,
            cache_path: cache_path_str,
            backend_name,
            vfs_config: &self.plan.vfs_config,
            format_info,
            snapshot_id: self
                .plan
                .command
                .snapshot_id
                .as_ref()
                .map(SnapshotId::as_str),
        }) {
            println!("{line}");
        }
        Ok(())
    }

    fn write_pid_file(&self) -> anyhow::Result<()> {
        let prepared = self.foreground.as_ref().context(
            "foreground mount session is missing prepared runtime before persisting the pid file",
        )?;
        if let Some(mount_lock) = self.mount_lock.as_ref() {
            mount_lock
                .persist_record_state(
                    &self.plan.actual_mount_path,
                    &self.plan.command.name,
                    std::process::id(),
                    Some(&prepared.cache_path),
                    utils::MountRecordStatus::Starting,
                    None,
                )
                .with_context(|| {
                    format!(
                        "failed to persist mount record for '{}'",
                        self.plan.actual_mount_path
                    )
                })?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum MountPhase {
    Starting,
    Attached,
    Failed(Option<&'static str>),
}

/// Mutable lifecycle state shared by the monitor thread and the native attach callback.
struct MountStatusMonitorState {
    phase: MountPhase,
    last_published: Option<(utils::MountRecordStatus, Option<&'static str>)>,
}

/// Immutable monitor configuration and synchronized publication state.
///
/// `state` protects only lifecycle flags and the last successfully published
/// value. `publication_lock` serializes the read-modify-write of the JSON
/// record, while synchronous file I/O happens without holding `state`.
struct MountStatusMonitorShared {
    vfs: Arc<StudioVfs>,
    mount_point: String,
    instance_id: String,
    state: Mutex<MountStatusMonitorState>,
    publication_lock: Mutex<()>,
}

/// Publishes native mount readiness and PostgreSQL lifecycle transitions.
struct MountStatusMonitor {
    shared: Arc<MountStatusMonitorShared>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl MountStatusMonitor {
    fn new_shared(
        vfs: Arc<StudioVfs>,
        mount_point: String,
        instance_id: String,
    ) -> Arc<MountStatusMonitorShared> {
        Arc::new(MountStatusMonitorShared {
            vfs,
            mount_point,
            instance_id,
            state: Mutex::new(MountStatusMonitorState {
                phase: MountPhase::Starting,
                // `write_pid_file` already persisted this state. Do not let
                // the first monitor poll overwrite a newer diagnostics record.
                last_published: Some((utils::MountRecordStatus::Starting, None)),
            }),
            publication_lock: Mutex::new(()),
        })
    }

    fn mark_attached(shared: &Arc<MountStatusMonitorShared>) -> MountStatusPublishOutcome {
        shared.state.lock().phase = MountPhase::Attached;
        Self::publish_state(shared)
    }

    fn mark_failed(&self, error: &anyhow::Error) {
        self.shared.state.lock().phase = MountPhase::Failed(controller_failure_state(error));
        const RETRIES: usize = 3;
        for attempt in 0..RETRIES {
            match Self::publish_state(&self.shared) {
                MountStatusPublishOutcome::Published => return,
                MountStatusPublishOutcome::Stop => {
                    self.stop.store(true, Ordering::Release);
                    return;
                }
                MountStatusPublishOutcome::Retry if attempt + 1 < RETRIES => {
                    std::thread::sleep(Duration::from_millis(10 * (attempt as u64 + 1)));
                }
                MountStatusPublishOutcome::Retry => {
                    warn!(
                        mount_point = %self.shared.mount_point,
                        "failed to publish final mount failure state after retries"
                    );
                }
            }
        }
    }

    fn publish_discovery(
        shared: &MountStatusMonitorShared,
        discovery: &crate::diagnostics::LocalDiagnosticsDiscovery,
    ) -> anyhow::Result<()> {
        let _guard = shared.publication_lock.lock();
        utils::update_mount_record_at(
            &utils::pid_file_path(&shared.mount_point)?,
            &shared.mount_point,
            &shared.instance_id,
            |record| record.diagnostics = Some(discovery.clone()),
        )?;
        Ok(())
    }

    fn publish_state(shared: &Arc<MountStatusMonitorShared>) -> MountStatusPublishOutcome {
        let _publication_guard = shared.publication_lock.lock();
        let (phase, last_published) = {
            let state = shared.state.lock();
            (state.phase, state.last_published)
        };
        let next = mount_record_state(phase, shared.vfs.sync_status());
        if last_published == Some(next) {
            return MountStatusPublishOutcome::Published;
        }

        match utils::update_mount_record_status(
            &shared.mount_point,
            &shared.instance_id,
            next.0,
            next.1,
        ) {
            Ok(()) => {
                let phase = shared.state.lock().phase;
                let current = mount_record_state(phase, shared.vfs.sync_status());
                if current == next {
                    shared.state.lock().last_published = Some(next);
                }
                MountStatusPublishOutcome::Published
            }
            Err(
                utils::MountRecordUpdateError::InstanceChanged { .. }
                | utils::MountRecordUpdateError::NotFound { .. },
            ) => {
                debug!(
                    mount_point = %shared.mount_point,
                    "stopping mount lifecycle monitor after mount record replacement or removal"
                );
                MountStatusPublishOutcome::Stop
            }
            Err(error) => {
                warn!(
                    error = ?error,
                    mount_point = %shared.mount_point,
                    "failed to publish mount lifecycle status"
                );
                MountStatusPublishOutcome::Retry
            }
        }
    }

    fn start(
        vfs: Arc<StudioVfs>,
        mount_point: String,
        instance_id: String,
    ) -> anyhow::Result<Self> {
        let shared = Self::new_shared(vfs, mount_point, instance_id);
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = stop.clone();
        let thread_shared = shared.clone();
        let thread = std::thread::Builder::new()
            .name("studiofs-mount-status".to_string())
            .spawn(move || {
                while !thread_stop.load(Ordering::Acquire) {
                    if matches!(
                        Self::publish_state(&thread_shared),
                        MountStatusPublishOutcome::Stop
                    ) {
                        break;
                    }
                    std::thread::park_timeout(MOUNT_STATUS_POLL_INTERVAL);
                }
            })
            .map_err(|error| anyhow::anyhow!("failed to start mount status monitor: {error}"))?;
        Ok(Self {
            shared,
            stop,
            thread: Some(thread),
        })
    }

    fn stop_and_join(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            thread.thread().unpark();
            if thread.join().is_err() {
                warn!("mount status monitor panicked during shutdown");
            }
        }
    }

    fn ready_callback(&self) -> Box<dyn FnOnce() + Send> {
        let shared = self.shared.clone();
        let stop = self.stop.clone();
        Box::new(move || {
            if matches!(
                Self::mark_attached(&shared),
                MountStatusPublishOutcome::Stop
            ) {
                stop.store(true, Ordering::Release);
            }
        })
    }
}

impl Drop for MountStatusMonitor {
    fn drop(&mut self) {
        self.stop_and_join();
    }
}

enum MountStatusPublishOutcome {
    Published,
    Retry,
    Stop,
}

fn should_retain_failed_mount_record(
    command_detach: bool,
    daemon_mount_point_env_present: bool,
) -> bool {
    command_detach || daemon_mount_point_env_present
}

fn mount_record_state(
    phase: MountPhase,
    sync_status: PgSyncStatus,
) -> (utils::MountRecordStatus, Option<&'static str>) {
    match phase {
        MountPhase::Starting => return (utils::MountRecordStatus::Starting, None),
        MountPhase::Failed(reason) => return (utils::MountRecordStatus::Failed, reason),
        MountPhase::Attached => {}
    }

    let (status, lifecycle) = match sync_status.lifecycle {
        PgSyncLifecycle::LocalReady => (utils::MountRecordStatus::Mounted, "local_ready"),
        PgSyncLifecycle::CatchingUp => (utils::MountRecordStatus::Mounted, "catching_up"),
        PgSyncLifecycle::TargetReached => (utils::MountRecordStatus::Mounted, "target_reached"),
        PgSyncLifecycle::AllocatorPending => {
            (utils::MountRecordStatus::Mounted, "allocator_pending")
        }
        PgSyncLifecycle::Live => (utils::MountRecordStatus::Live, "live"),
        PgSyncLifecycle::Degraded => (utils::MountRecordStatus::Degraded, "degraded"),
        PgSyncLifecycle::ReadOnlyCompatible => {
            (utils::MountRecordStatus::Degraded, "read_only_compatible")
        }
        PgSyncLifecycle::Fatal => (utils::MountRecordStatus::Failed, "fatal"),
    };
    (status, Some(lifecycle))
}

struct MountRuntimeGuard {
    prepared: PreparedMount,
    diagnostics_host: Option<LocalDiagnosticsHost>,
    mount_status_monitor: Option<MountStatusMonitor>,
    cleanup_completed: bool,
}

impl MountRuntimeGuard {
    fn new(prepared: PreparedMount) -> Self {
        Self {
            prepared,
            diagnostics_host: None,
            mount_status_monitor: None,
            cleanup_completed: false,
        }
    }

    fn launch(mut self) -> anyhow::Result<()> {
        #[cfg(all(test, target_os = "macos"))]
        let _test_lock = MOUNT_LAUNCH_TEST_LOCK.get_or_init(|| Mutex::new(())).lock();
        #[cfg(target_os = "macos")]
        let _signal_guard = studiofs_macfuse::ProcessSignalGuard::install_for_cli()?;
        let mount_result = self.launch_mount();
        // The parent needs a refusal only during startup. Once the bridge has
        // attached, even an error exit (including revocation) is an unmount.
        let retain_failed_record = if let Err(error) = &mount_result
            && let Some(monitor) = &self.mount_status_monitor
            && matches!(monitor.shared.state.lock().phase, MountPhase::Starting)
        {
            monitor.mark_failed(error);
            should_retain_failed_mount_record(
                self.prepared.plan.command.detach,
                std::env::var_os(daemon_mount_point_env_key()).is_some(),
            )
        } else {
            false
        };
        let cleanup_error = self.cleanup_with_record_removal(!retain_failed_record);
        let result = finish_mount_result(mount_result, cleanup_error);
        if result.is_ok() {
            log_unmount_farewell();
        }
        result
    }

    fn launch_mount(&mut self) -> anyhow::Result<()> {
        self.prepared.write_pid_file()?;
        self.start_mount_status_monitor()?;
        self.prepared.print_ready()?;
        self.serve_foreground()
    }

    fn start_mount_status_monitor(&mut self) -> anyhow::Result<()> {
        let foreground = self.prepared.foreground.as_ref().context(
            "foreground mount session is missing prepared runtime before status monitoring",
        )?;
        let instance_id = self
            .prepared
            .mount_lock
            .as_ref()
            .context("foreground mount session is missing lifecycle lock")?
            .instance_id()
            .to_string();
        let monitor = MountStatusMonitor::start(
            foreground.vfs.clone(),
            self.prepared.plan.actual_mount_path.clone(),
            instance_id,
        )?;
        self.mount_status_monitor = Some(monitor);
        Ok(())
    }

    fn stop_mount_status_monitor(&mut self) {
        if let Some(mut monitor) = self.mount_status_monitor.take() {
            monitor.stop_and_join();
        }
    }

    fn serve_foreground(&mut self) -> anyhow::Result<()> {
        let format_info_name = self
            .prepared
            .format_info
            .as_ref()
            .context(
                "foreground mount session is missing format metadata before foreground launch",
            )?
            .name
            .clone();
        let actual_mount_path = self.prepared.plan.actual_mount_path.clone();
        let read_only_mount = self.prepared.plan.read_only_mount;
        #[cfg(target_os = "linux")]
        let allow_other_mount = self.prepared.plan.allow_other_mount;
        #[cfg(all(unix, not(target_os = "linux")))]
        let run_in_foreground = self.prepared.plan.run_in_foreground;
        let (backend_name, runtime_handle, vfs, diagnostics_source, profiling_backend) = {
            let foreground = self.prepared.foreground.as_ref().context(
                "foreground mount session is missing prepared runtime before foreground launch",
            )?;
            (
                foreground.backend.name(),
                foreground.runtime.handle().clone(),
                foreground.vfs.clone(),
                foreground.diagnostics_source.clone(),
                foreground.profiling_backend.clone(),
            )
        };

        debug!(
            backend = backend_name,
            mount_point = %actual_mount_path,
            "starting mount backend"
        );
        let monitor = self
            .mount_status_monitor
            .as_ref()
            .context("mount status monitor was not started before backend launch")?;
        self.diagnostics_host = LocalDiagnosticsHost::start_best_effort(
            &runtime_handle,
            &actual_mount_path,
            diagnostics_source,
            profiling_backend,
            |discovery| MountStatusMonitor::publish_discovery(&monitor.shared, discovery),
        );
        let foreground = self
            .prepared
            .foreground
            .as_ref()
            .context("foreground runtime disappeared before backend launch")?;
        if foreground.access.is_revoked() {
            return Err(studiofs_meta::engine::MetaError::ControllerAccessDenied.into());
        }
        let ready = monitor.ready_callback();
        let (_mounted, on_attached): (Vec<_>, Vec<_>) =
            std::mem::take(&mut self.prepared.on_attached)
                .into_iter()
                .map(|hook| {
                    let (mounted, unmounted) = mpsc::channel();
                    (mounted, move || hook(unmounted))
                })
                .unzip();
        #[cfg(all(
            feature = "shared-demand",
            any(target_os = "linux", target_os = "macos", target_os = "windows")
        ))]
        let (tier_ready, _mounted_tier) = {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let worker = self
                .prepared
                .format_info
                .as_ref()
                .filter(|_| !read_only_mount && foreground.snapshot_mount.is_none())
                .and_then(|info| info.metadata.shared_metadata_url())
                .map(|url| vfs.mounted_tier(&runtime_handle, url.to_owned(), rx));
            (tx, worker)
        };
        let serve_result = foreground.backend.serve(BackendLaunch {
            access: foreground.access.clone(),
            vfs,
            runtime_handle,
            mount_point: actual_mount_path,
            volume_name: format_info_name,
            read_only: read_only_mount,
            #[cfg(target_os = "linux")]
            allow_other: allow_other_mount,
            mount_ready_callback: Box::new(move || {
                ready();
                #[cfg(all(
                    feature = "shared-demand",
                    any(target_os = "linux", target_os = "macos", target_os = "windows")
                ))]
                let _ = tier_ready.send(());
                for attached in on_attached {
                    attached();
                }
            }),
            #[cfg(all(unix, not(target_os = "linux")))]
            run_in_foreground,
        });

        serve_result.map_err(|error| anyhow::anyhow!("{backend_name} error: {error}"))?;
        if foreground.access.is_revoked() {
            return Err(studiofs_meta::engine::MetaError::ControllerAccessDenied.into());
        }
        Ok(())
    }

    fn cleanup_with_record_removal(&mut self, remove_mount_record: bool) -> Option<anyhow::Error> {
        let mut first_error = None;
        self.stop_mount_status_monitor();
        let foreground = self.prepared.foreground.take();

        if let Some(PreparedForegroundRuntime {
            cache_path,
            backend,
            vfs,
            runtime,
            diagnostics_source,
            profiling_backend,
            mut profiling,
            mut write_path_observability_publisher,
            snapshot_mount,
            ..
        }) = foreground
        {
            let snapshot_runtime_path = snapshot_mount.as_ref().map(|_| cache_path);
            write_path_observability_publisher.stop_and_join();

            if let Some(diagnostics_host) = self.diagnostics_host.take() {
                record_cleanup_error(
                    &mut first_error,
                    "diagnostics host shutdown",
                    stop_mount_diagnostics_host(&runtime, diagnostics_host),
                );
            }

            let runtime =
                match run_mount_vfs_shutdown(runtime, vfs, shutdown_upload_drain_timeout()) {
                    Ok((runtime, result)) => {
                        record_cleanup_error(&mut first_error, "VFS shutdown", result);
                        Some(runtime)
                    }
                    Err(error) => {
                        record_cleanup_error(&mut first_error, "VFS shutdown", Err(error));
                        None
                    }
                };

            if let Some(mut finish_profiling) = profiling.take() {
                finish_profiling();
            }

            // Release every foreground owner that can retain StudioVfs metadata
            // before shutting the runtime down, so redb observes a deterministic
            // final drop instead of being left to process teardown ordering.
            drop(diagnostics_source);
            drop(profiling_backend);
            drop(write_path_observability_publisher);
            drop(backend);
            info!("mount foreground owners released");

            if let Some(snapshot_mount) = snapshot_mount {
                if let Some(runtime) = runtime.as_ref() {
                    record_cleanup_error(
                        &mut first_error,
                        "snapshot mount lease shutdown",
                        run_snapshot_mount_shutdown(runtime, snapshot_mount),
                    );
                } else {
                    // Without a live runtime the async release cannot be awaited. Drop
                    // still cancels renewal and fences local access; PostgreSQL expiry
                    // provides the durable crash-cleanup path.
                    drop(snapshot_mount);
                    warn!(
                        "snapshot mount lease was left for durable expiry after VFS shutdown failure"
                    );
                }
            }

            let runtime_shutdown_succeeded = if let Some(runtime) = runtime {
                let result = shutdown_mount_runtime(runtime, runtime_shutdown_timeout());
                let succeeded = result.is_ok();
                record_cleanup_error(&mut first_error, "Tokio runtime shutdown", result);
                succeeded
            } else {
                false
            };

            if let Some(path) = snapshot_runtime_path {
                if runtime_shutdown_succeeded {
                    record_cleanup_error(
                        &mut first_error,
                        "snapshot mount runtime cleanup",
                        remove_snapshot_mount_runtime_dir(&path),
                    );
                } else {
                    warn!(
                        path = %path.display(),
                        "snapshot mount runtime cleanup was deferred after runtime shutdown failure"
                    );
                }
            }
        }

        if remove_mount_record {
            record_cleanup_error(
                &mut first_error,
                "mount record removal",
                utils::remove_pid_file(&self.prepared.plan.actual_mount_path),
            );
        }
        drop(self.prepared.mount_lock.take());

        self.cleanup_completed = true;
        first_error
    }
}

impl Drop for MountRuntimeGuard {
    fn drop(&mut self) {
        if self.cleanup_completed {
            return;
        }

        self.stop_mount_status_monitor();
        if let Err(error) = utils::remove_pid_file(&self.prepared.plan.actual_mount_path) {
            warn!(
                error = ?error,
                "failed to remove mount record during mount runtime guard drop"
            );
        }
        if let Some(foreground) = self.prepared.foreground.take() {
            let PreparedForegroundRuntime {
                cache_path,
                backend,
                vfs,
                runtime,
                diagnostics_source,
                profiling_backend,
                mut profiling,
                mut write_path_observability_publisher,
                snapshot_mount,
                ..
            } = foreground;
            let snapshot_runtime_path = snapshot_mount.as_ref().map(|_| cache_path);

            write_path_observability_publisher.stop_and_join();
            if let Some(mut finish_profiling) = profiling.take() {
                finish_profiling();
            }
            if let Some(diagnostics_host) = self.diagnostics_host.take()
                && let Err(error) = stop_mount_diagnostics_host(&runtime, diagnostics_host)
            {
                warn!(
                    error = ?error,
                    "diagnostics host shutdown failed during mount guard drop"
                );
            }

            let runtime =
                match run_mount_vfs_shutdown(runtime, vfs, shutdown_upload_drain_timeout()) {
                    Ok((runtime, result)) => {
                        if let Err(error) = result {
                            warn!(error = ?error, "VFS shutdown failed during mount guard drop");
                        }
                        Some(runtime)
                    }
                    Err(error) => {
                        warn!(error = ?error, "VFS shutdown panicked during mount guard drop");
                        None
                    }
                };
            let runtime_shutdown_available = runtime.is_some();

            drop(diagnostics_source);
            drop(profiling_backend);
            drop(write_path_observability_publisher);
            drop(backend);

            if let Some(snapshot_mount) = snapshot_mount {
                if let Some(runtime) = runtime.as_ref() {
                    if let Err(error) = run_snapshot_mount_shutdown(runtime, snapshot_mount) {
                        warn!(
                            error = ?error,
                            "failed to release snapshot lease during mount guard drop"
                        );
                    }
                } else {
                    drop(snapshot_mount);
                    warn!(
                        "snapshot mount lease was left for durable expiry during mount guard drop"
                    );
                }
            }
            drop(runtime);

            if let Some(path) = snapshot_runtime_path {
                if runtime_shutdown_available {
                    if let Err(error) = remove_snapshot_mount_runtime_dir(&path) {
                        warn!(error = ?error, "failed to remove snapshot mount runtime directory");
                    }
                } else {
                    warn!(
                        path = %path.display(),
                        "snapshot mount runtime cleanup was deferred after runtime shutdown failure"
                    );
                }
            }
        }
        drop(self.prepared.mount_lock.take());
    }
}

fn guard_mount_pid_file(actual_mount_path: &str) -> anyhow::Result<()> {
    guard_mount_pid_file_with(
        actual_mount_path,
        std::process::id(),
        utils::read_pid_file,
        utils::remove_pid_file,
        |mount_point| Ok(utils::acquire_mount_lock_after_probes(mount_point)?.is_none()),
    )
}

fn guard_mount_pid_file_with<ReadPid, RemovePid, IsMountActive>(
    actual_mount_path: &str,
    current_pid: u32,
    read_pid_file: ReadPid,
    remove_pid_file: RemovePid,
    is_mount_active: IsMountActive,
) -> anyhow::Result<()>
where
    ReadPid: Fn(&str) -> anyhow::Result<(u32, String, String)>,
    RemovePid: Fn(&str) -> anyhow::Result<()>,
    IsMountActive: Fn(&str) -> anyhow::Result<bool>,
{
    if let Ok((pid, _, _)) = read_pid_file(actual_mount_path) {
        if pid == current_pid {
            return Ok(());
        }
        if is_mount_active(actual_mount_path)? {
            anyhow::bail!(
                "Already mounted at '{}' (PID {}). Run `studiofs umount \"{}\"` first.",
                actual_mount_path,
                pid,
                actual_mount_path
            );
        }
        // The record exists but no process holds the lifecycle lock anymore.
        let _ = remove_pid_file(actual_mount_path);
    }
    Ok(())
}

struct ReadyBanner<'a> {
    requested_name: &'a str,
    actual_mount_path: &'a str,
    cache_size: &'a str,
    cache_path: &'a str,
    backend_name: &'a str,
    vfs_config: &'a VfsConfigValidated,
    format_info: &'a FormatInfo,
    snapshot_id: Option<&'a str>,
}

fn build_ready_banner_lines(banner: ReadyBanner<'_>) -> Vec<String> {
    let mut lines = vec![
        format!(
            "✓ Volume '{}' ready to mount at '{}'",
            banner.requested_name, banner.actual_mount_path
        ),
        format!("  Backend:      {}", banner.backend_name),
        format!("  Cache size:   {}", banner.cache_size),
        format!("  Cache path:   {}", banner.cache_path),
        format!(
            "  Storage:      {} / {}",
            banner.format_info.endpoint, banner.format_info.bucket
        ),
        format!(
            "  Invalidation: {}",
            match banner.format_info.metadata.backend {
                studiofs_meta::schema::MetadataBackend::Postgres => "PostgreSQL sync",
                studiofs_meta::schema::MetadataBackend::RedisCompatible => {
                    "Redis Pub/Sub + polling"
                }
                studiofs_meta::schema::MetadataBackend::RedbLocal => "local only",
            }
        ),
        format!(
            "  Uploads:      {} {}",
            banner.vfs_config.upload_worker_count,
            pluralize("worker", banner.vfs_config.upload_worker_count)
        ),
        format!(
            "  Maintenance:  cleanup every {} (grace {}, max deletes {})",
            format_duration_secs(banner.vfs_config.janitor_interval_secs),
            format_duration_secs(banner.vfs_config.janitor_skip_newer_secs),
            banner.vfs_config.janitor_max_deletes
        ),
    ];
    if let Some(snapshot_id) = banner.snapshot_id {
        lines.push(format!("  Snapshot:     {snapshot_id} (read-only)"));
    }
    lines
}

fn format_duration_secs(seconds: u64) -> String {
    if seconds != 0 && seconds.is_multiple_of(3600) {
        format!("{}h", seconds / 3600)
    } else if seconds != 0 && seconds.is_multiple_of(60) {
        format!("{}m", seconds / 60)
    } else {
        format!("{seconds}s")
    }
}

fn pluralize(unit: &str, count: usize) -> String {
    if count == 1 {
        unit.to_string()
    } else {
        format!("{unit}s")
    }
}

fn acquire_mount_lock(actual_mount_path: &str) -> anyhow::Result<utils::MountLockGuard> {
    guard_mount_pid_file(actual_mount_path)?;

    let Some(mount_lock) = utils::acquire_mount_lock_after_probes(actual_mount_path)? else {
        match utils::read_pid_file(actual_mount_path) {
            Ok((pid, _, _)) => anyhow::bail!(
                "Already mounted at '{}' (PID {}). Run `studiofs umount \"{}\"` first.",
                actual_mount_path,
                pid,
                actual_mount_path
            ),
            Err(_) => anyhow::bail!(
                "Already mounted at '{}'. Run `studiofs umount \"{}\"` first.",
                actual_mount_path,
                actual_mount_path
            ),
        }
    };

    let _ = utils::remove_pid_file(actual_mount_path);
    Ok(mount_lock)
}

fn read_live_mount_format_info<M: ?Sized + MetaFormat>(
    name: &str,
    live_meta: &M,
) -> anyhow::Result<FormatInfo> {
    let format = live_meta.get_format_info().with_context(|| {
        format!("failed to read format information from local metadata for volume '{name}'")
    })?;
    utils::validate_local_volume(name, &format)?;
    Ok(format)
}

const CONTROLLER_UNAVAILABLE: &str = "metadata controller unavailable; mount refused";

fn controller_failure_state(error: &anyhow::Error) -> Option<&'static str> {
    match error.downcast_ref::<studiofs_meta::engine::MetaError>()? {
        studiofs_meta::engine::MetaError::ControllerAccessDenied => {
            Some("controller_access_denied")
        }
        error if error.is_reachability_error() => Some("controller_unavailable"),
        _ => None,
    }
}

fn open_live_mount_meta(
    name: &str,
    meta_dir: &Path,
    read_only: bool,
) -> anyhow::Result<OpenedLiveMountMeta> {
    let db_path = meta_dir.join(format!("{name}.db"));
    debug!("opening volume {name:?} from {db_path:?}");
    let access = Arc::new(if read_only {
        MountAccess::default()
    } else {
        MountAccess::writable_live()
    });
    let source_meta = open_meta_engine_for_mount(
        &db_path,
        MetaOpenOptions {
            background_poll: metadata_background_poll_enabled(),
            defer_remote_startup_probes: true,
            ..Default::default()
        },
        access.clone(),
    )
    .map_err(|error| {
        if error.is_reachability_error() {
            anyhow::Error::new(error).context(CONTROLLER_UNAVAILABLE)
        } else {
            error.into()
        }
    })?;
    let format_info = read_live_mount_format_info(name, source_meta.as_ref())?;
    let runtime_meta = into_vfs_meta(source_meta.clone());
    Ok(OpenedLiveMountMeta {
        access,
        source_meta,
        runtime_meta,
        format_info,
    })
}

fn metadata_background_poll_enabled() -> bool {
    metadata_background_poll_enabled_with(|key| std::env::var(key))
}

fn metadata_background_poll_enabled_with<F>(read_var: F) -> bool
where
    F: Fn(&str) -> Result<String, std::env::VarError>,
{
    let disabled = read_var(E2E_DISABLE_METADATA_BACKGROUND_POLL_ENV)
        .ok()
        .as_deref()
        .map(str::trim)
        .is_some_and(|value| {
            value == "1"
                || value.eq_ignore_ascii_case("true")
                || value.eq_ignore_ascii_case("yes")
                || value.eq_ignore_ascii_case("on")
        });
    if disabled && !cfg!(debug_assertions) {
        warn!(
            env = E2E_DISABLE_METADATA_BACKGROUND_POLL_ENV,
            "metadata background polling disabled by environment"
        );
    }
    !disabled
}

const MOUNT_MARKER_VERIFY_TIMEOUT: Duration = Duration::from_secs(5);

fn storage_principal_fingerprint(access_key: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(b"studiofs-storage-principal-v1:");
    hasher.update(access_key.as_bytes());
    hex::encode(hasher.finalize())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct MarkerVerifiedRecord {
    uuid: String,
    endpoint: String,
    bucket: String,
    principal_fingerprint: String,
}

impl MarkerVerifiedRecord {
    fn for_format(format_info: &FormatInfo) -> Self {
        Self {
            uuid: format_info.uuid.clone(),
            endpoint: format_info.endpoint.clone(),
            bucket: format_info.bucket.clone(),
            principal_fingerprint: storage_principal_fingerprint(&format_info.access_key),
        }
    }
}

fn marker_verified_record_path(meta_dir: &Path, volume_name: &str) -> PathBuf {
    meta_dir.join(format!("{volume_name}.marker-verified.json"))
}

fn read_marker_verified_record(meta_dir: &Path, volume_name: &str) -> Option<MarkerVerifiedRecord> {
    let path = marker_verified_record_path(meta_dir, volume_name);
    let bytes = std::fs::read(&path).ok()?;
    serde_json::from_slice(&bytes).ok()
}

pub(in crate::cli) fn write_marker_verified_record(meta_dir: &Path, format_info: &FormatInfo) {
    let path = marker_verified_record_path(meta_dir, &format_info.name);
    let record = MarkerVerifiedRecord::for_format(format_info);
    if let Err(error) = utils::write_json_file_atomically(&path, &record) {
        warn!(
            volume = %format_info.name,
            path = %path.display(),
            error = %format!("{error:#}"),
            "failed to persist local bucket ownership marker verification record"
        );
    }
}

enum MountMarkerProbeOutcome {
    Verified,
    MissingOnReadOnly,
    Foreign(studiofs_data::VolumeMarker),
    Invalid(String),
    TimedOut,
    ProbeError(String),
}

#[derive(Debug, PartialEq, Eq)]
enum MountMarkerDecision {
    ProceedAndRecord,
    Proceed,
    WarnAndProceed(String),
    Refuse(String),
}

async fn probe_mount_volume_marker(
    store: &studiofs_data::DataStore,
    format_info: &FormatInfo,
    read_only: bool,
) -> MountMarkerProbeOutcome {
    if read_only {
        match store.read_volume_marker().await {
            Ok(None) => MountMarkerProbeOutcome::MissingOnReadOnly,
            Ok(Some(existing)) if existing.uuid == format_info.uuid => {
                MountMarkerProbeOutcome::Verified
            }
            Ok(Some(existing)) => MountMarkerProbeOutcome::Foreign(existing),
            Err(studiofs_data::store::DataError::InvalidVolumeMarker(reason)) => {
                MountMarkerProbeOutcome::Invalid(reason)
            }
            Err(err) => MountMarkerProbeOutcome::ProbeError(err.to_string()),
        }
    } else {
        let backend = studiofs_data::VolumeMarkerBackend::from(format_info.metadata.backend);
        match store.ensure_volume_marker(backend).await {
            Ok(
                studiofs_data::VolumeMarkerClaim::Claimed(_)
                | studiofs_data::VolumeMarkerClaim::AlreadyOurs(_),
            ) => MountMarkerProbeOutcome::Verified,
            Ok(studiofs_data::VolumeMarkerClaim::Foreign(existing)) => {
                MountMarkerProbeOutcome::Foreign(existing)
            }
            Err(studiofs_data::store::DataError::InvalidVolumeMarker(reason)) => {
                MountMarkerProbeOutcome::Invalid(reason)
            }
            Err(err) => MountMarkerProbeOutcome::ProbeError(err.to_string()),
        }
    }
}

fn decide_mount_volume_marker(
    outcome: MountMarkerProbeOutcome,
    format_info: &FormatInfo,
    read_only: bool,
    has_matching_record: bool,
) -> MountMarkerDecision {
    match outcome {
        MountMarkerProbeOutcome::Verified => MountMarkerDecision::ProceedAndRecord,
        MountMarkerProbeOutcome::MissingOnReadOnly => MountMarkerDecision::Proceed,
        MountMarkerProbeOutcome::Foreign(existing) => {
            let mode = if read_only { "read-only" } else { "writable" };
            MountMarkerDecision::Refuse(format!(
                "bucket '{}' has a volume ownership marker for '{}' owned by a different volume UUID {} (backend: {}); refusing {mode} mount for volume UUID {}",
                format_info.bucket,
                format_info.name,
                existing.uuid,
                existing.backend,
                format_info.uuid,
            ))
        }
        MountMarkerProbeOutcome::Invalid(reason) => MountMarkerDecision::Refuse(format!(
            "bucket '{}' has a malformed volume ownership marker for '{}': {reason}",
            format_info.bucket, format_info.name,
        )),
        MountMarkerProbeOutcome::TimedOut => {
            if read_only || has_matching_record {
                MountMarkerDecision::WarnAndProceed(
                    "timed out verifying bucket ownership marker at mount startup; continuing local-first mount"
                        .to_owned(),
                )
            } else {
                MountMarkerDecision::Refuse(format!(
                    "timed out verifying bucket ownership marker for '{}' and no prior local verification exists for this endpoint and bucket; retry once S3 is reachable",
                    format_info.name,
                ))
            }
        }
        MountMarkerProbeOutcome::ProbeError(err) => {
            if read_only || has_matching_record {
                MountMarkerDecision::WarnAndProceed(format!(
                    "could not verify bucket ownership marker at mount startup ({err}); continuing local-first mount"
                ))
            } else {
                MountMarkerDecision::Refuse(format!(
                    "bucket ownership for '{}' could not be verified yet ({err}) and no prior local verification exists for this endpoint and bucket; retry once S3 is reachable",
                    format_info.name,
                ))
            }
        }
    }
}

async fn verify_mount_volume_marker(
    store: &studiofs_data::DataStore,
    format_info: &FormatInfo,
    read_only: bool,
    meta_dir: &Path,
    record_verification: bool,
) -> anyhow::Result<()> {
    let outcome = match tokio::time::timeout(
        MOUNT_MARKER_VERIFY_TIMEOUT,
        probe_mount_volume_marker(store, format_info, read_only),
    )
    .await
    {
        Ok(outcome) => outcome,
        Err(_) => MountMarkerProbeOutcome::TimedOut,
    };
    let has_matching_record = read_marker_verified_record(meta_dir, &format_info.name)
        .is_some_and(|record| record == MarkerVerifiedRecord::for_format(format_info));
    match decide_mount_volume_marker(outcome, format_info, read_only, has_matching_record) {
        MountMarkerDecision::ProceedAndRecord => {
            if record_verification {
                write_marker_verified_record(meta_dir, format_info);
            }
            Ok(())
        }
        MountMarkerDecision::Proceed => Ok(()),
        MountMarkerDecision::WarnAndProceed(message) => {
            warn!(
                volume = %format_info.name,
                read_only,
                "{message}"
            );
            Ok(())
        }
        MountMarkerDecision::Refuse(message) => anyhow::bail!("{message}"),
    }
}

fn apply_mount_endpoint_override(
    mut format_info: FormatInfo,
    endpoint: Option<&str>,
) -> anyhow::Result<FormatInfo> {
    if let Some(endpoint) = endpoint {
        let endpoint = normalize_s3_endpoint_transport(endpoint)?;
        info!("overriding S3 endpoint for this mount session");
        format_info.endpoint = endpoint;
    } else {
        format_info.endpoint = normalize_s3_endpoint_transport(&format_info.endpoint)?;
    }
    Ok(format_info)
}

fn resolve_mount_source(command: &MountCommand) -> anyhow::Result<MountMetaSession> {
    if command.snapshot_id.is_none() {
        return resolve_mount_meta_session(
            &command.name,
            &command.meta_dir,
            command.endpoint.as_deref(),
            command.read_only,
        );
    }
    let volume = snapshot::resolve_volume(&utils::get_client_root()?, &command.name)?;
    Ok(MountMetaSession {
        access: Arc::new(MountAccess::default()),
        source: MountSource::Snapshot {
            engine: volume.engine,
            context: volume.context,
        },
        format_info: apply_mount_endpoint_override(
            volume.format_info,
            command.endpoint.as_deref(),
        )?,
        read_only_mount: true,
    })
}

fn resolve_mount_meta_session(
    name: &str,
    meta_dir: &Path,
    endpoint: Option<&str>,
    read_only: bool,
) -> anyhow::Result<MountMetaSession> {
    let OpenedLiveMountMeta {
        access,
        source_meta,
        runtime_meta,
        format_info,
    } = open_live_mount_meta(name, meta_dir, read_only)?;
    let mut session = MountMetaSession {
        access,
        source: MountSource::Live {
            source_meta,
            meta: runtime_meta,
        },
        format_info,
        read_only_mount: read_only,
    };

    session.format_info = apply_mount_endpoint_override(session.format_info, endpoint)?;

    debug!(
        "mounting volume '{}' (storage: endpoint={}, bucket={})",
        session.format_info.name, session.format_info.endpoint, session.format_info.bucket
    );

    Ok(session)
}

// ─── Daemon spawn ────────────────────────────────────────────────────────────

#[cfg(windows)]
fn configure_windows_daemon(cmd: &mut std::process::Command) -> anyhow::Result<()> {
    use std::os::windows::io::AsRawHandle;
    use std::os::windows::process::CommandExt;
    use windows::Win32::Foundation::{
        HANDLE, HANDLE_FLAG_INHERIT, HANDLE_FLAGS, SetHandleInformation,
    };
    use windows::Win32::Storage::FileSystem::{FILE_TYPE_DISK, FILE_TYPE_PIPE, GetFileType};

    // Stdio::null replaces the daemon's standard streams, but CreateProcess
    // also inherits other inheritable handles. A duplicate launcher pipe
    // keeps a caller waiting for EOF until the daemon itself unmounts, and a
    // duplicate of a redirected output file keeps that file open as long.
    for raw in [
        std::io::stdout().as_raw_handle(),
        std::io::stderr().as_raw_handle(),
    ] {
        let handle = HANDLE(raw);
        // SAFETY: these are borrowed process streams. Only the inheritance
        // flag changes, and the launcher retains ownership until exit.
        unsafe {
            if !handle.is_invalid()
                && [FILE_TYPE_DISK, FILE_TYPE_PIPE].contains(&GetFileType(handle))
            {
                SetHandleInformation(handle, HANDLE_FLAG_INHERIT.0, HANDLE_FLAGS(0))?;
            }
        }
    }

    const DETACHED_PROCESS: u32 = 0x0000_0008;
    const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
    cmd.creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);
    Ok(())
}

/// Let a background StudioFS process outlive this one and its terminal.
pub(crate) fn detach_process(cmd: &mut std::process::Command) -> anyhow::Result<()> {
    #[cfg(windows)]
    configure_windows_daemon(cmd)?;

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // Create a new session so the child is fully detached from the terminal.
        unsafe {
            // SAFETY: `setsid` is run in the pre-exec hook before `exec`; no Rust
            // state is touched after this point in the parent process.
            cmd.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }
    Ok(())
}

/// Re-execute the current process without `-d`/`--detach`, detached from the
/// terminal. The child enables daily-rotated tracing logs under the client root.
fn spawn_daemon(
    name: &str,
    mount_point: &str,
    meta_dir: &Path,
    read_only: bool,
    snapshot: bool,
) -> anyhow::Result<()> {
    let logs_dir = utils::get_logs_dir()?;
    let log_stem = if snapshot {
        // The daemon verifies the remote identity. Preflight authenticated
        // diagnostics here so a detached caller gets an actionable refusal.
        let (info, _) =
            snapshot::local_snapshot_identity(&meta_dir.join(format!("{name}.db")), name)?;
        format!("{}-snapshot", compose_daemon_log_stem(name, &info.uuid))
    } else {
        daemon_log_stem(name, meta_dir)?
    };
    let today = Timestamp::now().strftime("%Y-%m-%d").to_string();
    let current_exe = std::env::current_exe()?;
    let plan = build_daemon_spawn_plan(
        std::env::args().skip(1),
        &logs_dir,
        current_exe,
        mount_point,
        log_stem,
        &today,
    );

    let mut cmd = std::process::Command::new(&plan.current_exe);
    cmd.args(&plan.args)
        .env("STUDIOFS_DAEMON_LOG_STEM", &plan.log_stem)
        .env("STUDIOFS_DAEMON_LOG_DIR", &logs_dir)
        .env(plan.mount_point_env_key, &plan.mount_point)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());

    detach_process(&mut cmd)?;

    let mut child = cmd
        .spawn()
        .map_err(|e| anyhow::anyhow!("failed to spawn background mount process: {e}"))?;
    let pid = child.id();

    let record = wait_for_daemon_mount_record(
        mount_point,
        pid,
        &mut child,
        DaemonRecordWait {
            publish_timeout: DAEMON_RECORD_PUBLISH_TIMEOUT,
            write_authority_timeout: DAEMON_WRITE_AUTHORITY_TIMEOUT,
            poll_interval: DAEMON_RECORD_PUBLISH_POLL_INTERVAL,
        },
    )
    .map_err(|error| daemon_startup_error(error, &plan.log_path))?;

    let status = record.status;
    println!(
        "✓ Volume '{}' mounted at '{}' in background (PID: {}, status: {}, sync: {})",
        name,
        mount_point,
        pid,
        status,
        record.sync_lifecycle.as_deref().unwrap_or("unknown")
    );
    if status != utils::MountRecordStatus::Live && !read_only {
        println!(
            "  Write access is not granted yet: new files and writes fail with permission denied until sync reaches 'live'."
        );
    }
    println!("  Log file: {}", plan.log_path.display());
    println!("  To unmount: studiofs umount \"{}\"", mount_point);

    Ok(())
}

/// Bounds for waiting on the daemon's mount record after `--detach` spawns it.
#[derive(Debug, Clone, Copy)]
struct DaemonRecordWait {
    /// Deadline for the daemon to attach the native mount.
    publish_timeout: Duration,
    /// Extra wait after attachment for write authority or a settled lifecycle.
    write_authority_timeout: Duration,
    poll_interval: Duration,
}

fn daemon_startup_error(error: anyhow::Error, log_path: &Path) -> anyhow::Error {
    error.context(format!("check daemon log file at '{}'", log_path.display()))
}

fn wait_for_daemon_mount_record(
    mount_point: &str,
    expected_pid: u32,
    child: &mut std::process::Child,
    wait: DaemonRecordWait,
) -> anyhow::Result<utils::MountRecordInfo> {
    wait_for_daemon_mount_record_with(
        mount_point,
        expected_pid,
        wait,
        utils::read_mount_record,
        || Ok(child.try_wait()?.is_none()),
    )
}

/// Wait until the daemon reports a mount state that callers can act on.
///
/// `mounted` proves native attachment, but a fresh client rejects new
/// mutations until startup sync is `live`. Keep polling through that window so
/// a create right after `--detach` returns does not fail with EACCES; a mount
/// still pending after the bounded wait is returned as `mounted`.
fn wait_for_daemon_mount_record_with<ReadPid, IsChildAlive>(
    mount_point: &str,
    expected_pid: u32,
    wait: DaemonRecordWait,
    read_pid_file: ReadPid,
    mut is_child_alive: IsChildAlive,
) -> anyhow::Result<utils::MountRecordInfo>
where
    ReadPid: Fn(&str) -> anyhow::Result<utils::MountRecordInfo>,
    IsChildAlive: FnMut() -> anyhow::Result<bool>,
{
    let deadline = std::time::Instant::now() + wait.publish_timeout;
    let mut write_authority_deadline = None;
    let mut attached = None;
    loop {
        let mut settled = None;
        if let Ok(record) = read_pid_file(mount_point)
            && record.pid == expected_pid
        {
            match record.status {
                utils::MountRecordStatus::Live | utils::MountRecordStatus::Degraded => {
                    settled = Some(record);
                }
                utils::MountRecordStatus::Mounted => {
                    write_authority_deadline.get_or_insert_with(|| {
                        std::time::Instant::now() + wait.write_authority_timeout
                    });
                    attached = Some(record);
                }
                utils::MountRecordStatus::Failed => {
                    match record.sync_lifecycle.as_deref() {
                        Some("controller_access_denied") => {
                            return Err(
                                studiofs_meta::engine::MetaError::ControllerAccessDenied.into()
                            );
                        }
                        Some("controller_unavailable") => anyhow::bail!(CONTROLLER_UNAVAILABLE),
                        _ => {}
                    }
                    anyhow::bail!(
                        "background mount process reported failed mount state for '{}'",
                        mount_point
                    );
                }
                utils::MountRecordStatus::Starting => {}
            }
        }
        // Checked even when this poll could not read the record, so a record
        // that disappears after attachment cannot extend the wait unbounded.
        if settled.is_none()
            && write_authority_deadline
                .is_some_and(|authority_deadline| std::time::Instant::now() >= authority_deadline)
        {
            settled = attached.take();
        }

        let published = settled.is_some() || write_authority_deadline.is_some();
        if !is_child_alive()? {
            let phase = if published { "after" } else { "before" };
            anyhow::bail!(
                "background mount process exited {phase} publishing mount state for '{}'",
                mount_point
            );
        }
        if let Some(record) = settled {
            return Ok(record);
        }

        if !published && std::time::Instant::now() >= deadline {
            anyhow::bail!(
                "background mount startup still pending for '{}' after {}s (PID {expected_pid}). The mount may complete later. Check mount status before retrying.",
                mount_point,
                wait.publish_timeout.as_secs()
            );
        }

        std::thread::sleep(wait.poll_interval);
    }
}

fn build_daemon_spawn_plan<I>(
    raw_args: I,
    logs_dir: &Path,
    current_exe: PathBuf,
    mount_point: &str,
    log_stem: String,
    today: &str,
) -> DaemonSpawnPlan
where
    I: IntoIterator<Item = String>,
{
    DaemonSpawnPlan {
        current_exe,
        args: daemon_cli_args_from(raw_args),
        log_path: daemon_log_path(logs_dir, &log_stem, today),
        log_stem,
        mount_point: mount_point.to_string(),
        mount_point_env_key: daemon_mount_point_env_key(),
    }
}

fn daemon_cli_args_from<I>(args: I) -> Vec<String>
where
    I: IntoIterator<Item = String>,
{
    args.into_iter()
        .filter(|arg| arg != "-d" && arg != "--detach")
        .collect()
}

fn daemon_log_path(logs_dir: &Path, log_stem: &str, today: &str) -> PathBuf {
    logs_dir.join(format!("{log_stem}.log.{today}"))
}

fn daemon_mount_point_env_key() -> &'static str {
    #[cfg(windows)]
    {
        "STUDIOFS_DAEMON_MOUNT_POINT_INTERNAL"
    }

    #[cfg(not(windows))]
    {
        "STUDIOFS_DAEMON_MOUNT_POINT"
    }
}

fn daemon_log_stem(name: &str, meta_dir: &Path) -> anyhow::Result<String> {
    let db_path = meta_dir.join(format!("{name}.db"));
    // The child owns admission and recovery. Selecting a log file must not start
    // a second engine or contact the controller before the child opens the root.
    match studiofs_meta::RedbMetaEngine::read_format_info_readonly(&db_path) {
        Ok(info) => {
            utils::validate_local_volume(name, &info)?;
            Ok(compose_daemon_log_stem(name, &info.uuid))
        }
        Err(error) if error.is_redb_repair_needed() => Ok(sanitize_log_component(name)),
        Err(error) => Err(error.into()),
    }
}

fn compose_daemon_log_stem(name: &str, volume_uuid: &str) -> String {
    format!("{}-{volume_uuid}", sanitize_log_component(name))
}

fn sanitize_log_component(raw: &str) -> String {
    let sanitized: String = raw
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .collect();
    if sanitized.is_empty() {
        "volume".to_string()
    } else {
        sanitized
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diagnostics;
    use crate::investigation::{
        DiagnosticsPreset, InvestigationStore, NewTimelineEntry, ProfilingCaptureMode,
        ProfilingWindowStatus, TimelineEntryKind, TimelineEntrySource,
        lock_investigation_test_mutex, set_test_store_base_dir,
    };
    #[cfg(windows)]
    use std::collections::HashSet;
    use std::io;
    use std::path::Path;
    #[cfg(windows)]
    use std::sync::OnceLock;
    use std::sync::{Arc, Mutex};
    use tempfile::TempDir;

    use studiofs_meta::RedbMetaEngine;

    #[test]
    fn publisher_idle_stop_wakes_and_joins() {
        let stop = Arc::new(PublisherStop::default());
        let (ready, idle) = mpsc::channel();
        let (done, joined) = mpsc::channel();
        let worker = stop.clone();
        let (published, samples) = mpsc::channel();
        let handle = std::thread::spawn(move || {
            WritePathObservabilityPublisher::run(
                &worker,
                || published.send(()).unwrap(),
                || {
                    ready.send(()).unwrap();
                    Duration::from_secs(10)
                },
            );
        });
        let mut publisher = WritePathObservabilityPublisher {
            stop,
            handle: Some(handle),
        };
        idle.recv_timeout(Duration::from_secs(2)).unwrap();
        let stopper = std::thread::spawn(move || {
            publisher.stop_and_join();
            let _ = done.send(());
        });
        joined
            .recv_timeout(Duration::from_secs(2))
            .expect("join should interrupt idle interval");
        stopper.join().unwrap();
        assert_eq!(
            samples.try_iter().count(),
            2,
            "initial and final pre-drain snapshots"
        );
    }

    type BackendInspect = Arc<dyn Fn(&BackendLaunch) -> io::Result<()> + Send + Sync>;

    #[derive(Clone)]
    struct FakeBackend {
        events: Arc<Mutex<Vec<String>>>,
        fail: bool,
        inspect: Option<BackendInspect>,
    }

    impl MountBackend for FakeBackend {
        fn name(&self) -> &'static str {
            "FakeBackend"
        }

        fn serve(&self, launch: BackendLaunch) -> io::Result<()> {
            self.events.lock().expect("lock events").push(format!(
                "{}:{}:{}",
                launch.mount_point, launch.volume_name, launch.read_only
            ));
            if let Some(inspect) = &self.inspect {
                inspect(&launch)?;
            }
            if self.fail {
                Err(io::Error::other("boom"))
            } else {
                (launch.mount_ready_callback)();
                Ok(())
            }
        }
    }

    struct PanicBackend;

    impl MountBackend for PanicBackend {
        fn name(&self) -> &'static str {
            "PanicBackend"
        }

        fn serve(&self, _launch: BackendLaunch) -> io::Result<()> {
            panic!("simulated mount backend panic");
        }
    }

    fn postgres_format_info(name: &str) -> FormatInfo {
        let mut format_info = FormatInfo::new(
            name.to_string(),
            format!("{name}-uuid"),
            studiofs_meta::FormatInfoDataStore {
                endpoint: "test-storage-endpoint".to_string(),
                bucket: "test-bucket".to_string(),
                access_key: "test-access-key".to_string(),
                secret_key: "test-secret-key".to_string(),
                region: String::new(),
            },
            4,
        )
        .expect("generate format info");
        format_info.metadata.backend = studiofs_meta::schema::MetadataBackend::Postgres;
        format_info
    }

    struct LocalFormatMeta {
        format_info: FormatInfo,
    }

    impl MetaFormat for LocalFormatMeta {
        fn set_format_info(&self, _info: &FormatInfo) -> studiofs_meta::engine::MetaResult<()> {
            Ok(())
        }

        fn get_format_info(&self) -> studiofs_meta::engine::MetaResult<FormatInfo> {
            Ok(self.format_info.clone())
        }
    }

    #[test]
    fn rustcrypto_storage_principal_fingerprint() {
        assert_eq!(
            super::storage_principal_fingerprint("example"),
            "a6734423a1cf98f4f224b02bc69f488f7d43cd6fd17315bfa66054866cd88150"
        );
    }

    #[test]
    fn read_live_mount_format_info_requires_the_requested_volume_and_cache_id() {
        let mut meta = LocalFormatMeta {
            format_info: postgres_format_info("demo"),
        };
        assert!(read_live_mount_format_info("archive", &meta).is_err());
        meta.format_info.uuid.clear();
        assert!(read_live_mount_format_info("demo", &meta).is_err());
    }

    #[test]
    fn read_live_mount_format_info_uses_local_format_without_remote_validation() {
        let expected = postgres_format_info("demo");
        let meta = LocalFormatMeta {
            format_info: expected.clone(),
        };

        let actual = read_live_mount_format_info("demo", &meta)
            .expect("local format metadata should admit the mount without PostgreSQL");

        assert_eq!(actual.uuid, expected.uuid);
        assert_eq!(actual.metadata.backend, expected.metadata.backend);
    }

    struct FailingFormatMeta;

    impl MetaFormat for FailingFormatMeta {
        fn set_format_info(&self, _info: &FormatInfo) -> studiofs_meta::engine::MetaResult<()> {
            Ok(())
        }

        fn get_format_info(&self) -> studiofs_meta::engine::MetaResult<FormatInfo> {
            Err(studiofs_meta::engine::MetaError::NotFormatted)
        }
    }

    #[test]
    fn read_live_mount_format_info_adds_local_format_error_context() {
        let error = read_live_mount_format_info("demo", &FailingFormatMeta)
            .expect_err("local format metadata errors must reject mount preparation");

        assert!(
            error.to_string().contains(
                "failed to read format information from local metadata for volume 'demo'"
            )
        );
        assert!(error.chain().any(|cause| {
            matches!(
                cause.downcast_ref::<studiofs_meta::engine::MetaError>(),
                Some(studiofs_meta::engine::MetaError::NotFormatted)
            )
        }));
    }

    fn seed_mount_meta_db(
        temp: &TempDir,
        name: &str,
    ) -> (PathBuf, Arc<RedbMetaEngine>, FormatInfo) {
        let meta_dir = temp.path().join("meta");
        std::fs::create_dir_all(&meta_dir).expect("create meta dir");
        let db_path = meta_dir.join(format!("{name}.db"));
        let engine = Arc::new(RedbMetaEngine::open(&db_path).expect("open redb"));
        let format_info = FormatInfo::new(
            name.to_string(),
            format!("{name}-uuid"),
            studiofs_meta::FormatInfoDataStore {
                endpoint: "https://storage.example".to_string(),
                bucket: "bucket-demo".to_string(),
                access_key: "access-key".to_string(),
                secret_key: "secret-key".to_string(),
                region: String::new(),
            },
            4,
        )
        .expect("generate format info");
        engine
            .set_format_info(&format_info)
            .expect("set format info");
        engine.init_root(0, 0).expect("init root");
        write_marker_verified_record(&meta_dir, &format_info);
        (meta_dir, engine, format_info)
    }

    fn startup_settings_config(
        mount_point: String,
        cache_dir: Option<PathBuf>,
        cache_size: Option<&str>,
    ) -> settings::StudioFsConfig {
        settings::StudioFsConfig {
            mount_point: Some(mount_point),
            cache_dir: cache_dir.map(|path| path.to_string_lossy().into_owned()),
            cache_size: cache_size.map(str::to_string),
            allow_other: None,
            vfs: VfsConfigRaw::default(),
        }
    }

    #[cfg(not(windows))]
    fn startup_mount_point(temp: &TempDir) -> String {
        temp.path().join("mnt").to_string_lossy().into_owned()
    }

    #[cfg(windows)]
    fn windows_test_mount_claims() -> &'static parking_lot::Mutex<HashSet<String>> {
        static CLAIMS: OnceLock<parking_lot::Mutex<HashSet<String>>> = OnceLock::new();
        CLAIMS.get_or_init(|| parking_lot::Mutex::new(HashSet::new()))
    }

    #[cfg(windows)]
    struct WindowsTestMountClaim {
        mount_point: String,
    }

    #[cfg(windows)]
    impl WindowsTestMountClaim {
        fn as_str(&self) -> &str {
            &self.mount_point
        }
    }

    #[cfg(windows)]
    impl std::fmt::Display for WindowsTestMountClaim {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(&self.mount_point)
        }
    }

    #[cfg(windows)]
    impl std::ops::Deref for WindowsTestMountClaim {
        type Target = str;

        fn deref(&self) -> &Self::Target {
            self.as_str()
        }
    }

    #[cfg(windows)]
    impl AsRef<str> for WindowsTestMountClaim {
        fn as_ref(&self) -> &str {
            self.as_str()
        }
    }

    #[cfg(windows)]
    impl Drop for WindowsTestMountClaim {
        fn drop(&mut self) {
            windows_test_mount_claims().lock().remove(&self.mount_point);
        }
    }

    #[cfg(windows)]
    fn windows_test_mount_point_is_available(mount_point: &str) -> bool {
        let drive_root = format!("{mount_point}\\");
        if Path::new(&drive_root).exists() {
            return false;
        }
        !utils::mount_is_active(mount_point).unwrap_or(false)
    }

    #[cfg(windows)]
    fn reserve_windows_test_mount_point(excluded: &[&str]) -> WindowsTestMountClaim {
        let mut claims = windows_test_mount_claims().lock();
        for letter in (b'D'..=b'Z').rev() {
            let mount_point = format!("{}:", char::from(letter));
            if claims.contains(&mount_point)
                || excluded.iter().any(|excluded| *excluded == mount_point)
            {
                continue;
            }
            if windows_test_mount_point_is_available(&mount_point) {
                claims.insert(mount_point.clone());
                return WindowsTestMountClaim { mount_point };
            }
        }
        panic!("no free Windows drive letters available for mount-session tests");
    }

    #[cfg(windows)]
    #[test]
    fn windows_test_mount_point_reservations_do_not_accumulate_after_test_threads_exit() {
        let mut completed_reservations = 0;
        for _ in 0..32 {
            let mount_point = std::thread::spawn(|| {
                let claim = reserve_windows_test_mount_point(&[]);
                claim.to_string()
            })
            .join()
            .expect("test thread joins");
            assert!(
                mount_point.ends_with(':'),
                "reserved a Windows drive mount point"
            );
            completed_reservations += 1;
        }
        assert_eq!(
            completed_reservations, 32,
            "test thread exit should release mount claims for reuse"
        );
    }

    #[cfg(windows)]
    fn startup_mount_point(_: &TempDir) -> WindowsTestMountClaim {
        reserve_windows_test_mount_point(&[])
    }

    fn mount_command(
        name: &str,
        meta_dir: &Path,
        mount_point: Option<String>,
        cache_dir: Option<PathBuf>,
        cache_size: Option<&str>,
    ) -> MountCommand {
        MountCommand {
            name: name.to_string(),
            meta_dir: meta_dir.to_path_buf(),
            mount_point,
            cache_dir,
            cache_size: cache_size.map(str::to_string),
            principal: None,
            foreground: false,
            detach: false,
            profile: None,
            read_only: false,
            allow_other: None,
            endpoint: None,
            runtime_tuning: PublicRuntimeTuningArgs::default(),
            snapshot_id: None,
        }
    }

    fn resolve_default_cache_for_client_root(root: &Path, name: &str) -> PathBuf {
        let root = std::path::absolute(root).expect("absolute client root");
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let meta_dir = root.join("meta").join(name);
        std::fs::create_dir_all(&meta_dir).expect("create meta dir");
        let mount_point = startup_mount_point(&temp);
        let plan = MountPlan::resolve(MountRequest {
            command: mount_command(name, &meta_dir, Some(mount_point.to_string()), None, None),
            settings_config: startup_settings_config(mount_point.to_string(), None, None),
        })
        .expect("mount plan resolved");
        plan.base_cache_path
    }

    #[test]
    fn validate_endpoint_override_accepts_http_urls_and_bare_host_port() {
        validate_endpoint_override(Some("https://s3.example.com")).expect("https url");
        validate_endpoint_override(Some("http://192.168.1.20:10000")).expect("explicit http url");
        validate_endpoint_override(Some("http://127.0.0.1:9000")).expect("full url");
        validate_endpoint_override(Some("http://[::1]:9000")).expect("ipv6 loopback");
        validate_endpoint_override(Some("127.0.0.1:9000")).expect("bare loopback");
        validate_endpoint_override(None).expect("none");
    }

    #[test]
    fn validate_endpoint_override_rejects_invalid_urls() {
        for endpoint in [
            "ftp://127.0.0.1:9000",
            "://missing-scheme",
            "192.168.1.20:10000",
        ] {
            let err =
                validate_endpoint_override(Some(endpoint)).expect_err("invalid endpoint rejected");
            assert!(err.to_string().contains("invalid S3 endpoint"));
            assert!(!err.to_string().contains("access-key"));
            assert!(!err.to_string().contains("secret-key"));
        }
    }

    #[test]
    fn ready_banner_summarizes_startup_settings_once() {
        let mut format_info = FormatInfo::new(
            "test".to_string(),
            "test-uuid".to_string(),
            studiofs_meta::FormatInfoDataStore {
                endpoint: "https://s3.example".to_string(),
                bucket: "studiofs".to_string(),
                access_key: "access-key".to_string(),
                secret_key: "secret-key".to_string(),
                region: String::new(),
            },
            4,
        )
        .expect("generate format info");
        format_info.metadata.backend = studiofs_meta::schema::MetadataBackend::Postgres;
        let vfs_config = VfsConfigRaw {
            janitor_interval_secs: Some(1800),
            janitor_skip_newer_secs: Some(900),
            janitor_max_deletes: Some(500),
            upload_worker_count: Some(20),
            ..VfsConfigRaw::default()
        }
        .validate()
        .expect("valid vfs config");

        let lines = build_ready_banner_lines(ReadyBanner {
            requested_name: "test",
            actual_mount_path: "Z:",
            cache_size: "200GB",
            cache_path: r"E:\cache\test-uuid",
            backend_name: "WinFSP",
            vfs_config: &vfs_config,
            format_info: &format_info,
            snapshot_id: None,
        });

        assert_eq!(
            lines,
            vec![
                "✓ Volume 'test' ready to mount at 'Z:'".to_string(),
                "  Backend:      WinFSP".to_string(),
                "  Cache size:   200GB".to_string(),
                r"  Cache path:   E:\cache\test-uuid".to_string(),
                "  Storage:      https://s3.example / studiofs".to_string(),
                "  Invalidation: PostgreSQL sync".to_string(),
                "  Uploads:      20 workers".to_string(),
                "  Maintenance:  cleanup every 30m (grace 15m, max deletes 500)".to_string(),
            ]
        );

        let mut redis_format_info = format_info.clone();
        redis_format_info.metadata.backend =
            studiofs_meta::schema::MetadataBackend::RedisCompatible;
        let redis_lines = build_ready_banner_lines(ReadyBanner {
            requested_name: "test",
            actual_mount_path: "Z:",
            cache_size: "200GB",
            cache_path: r"E:\cache\test-uuid",
            backend_name: "WinFSP",
            vfs_config: &vfs_config,
            format_info: &redis_format_info,
            snapshot_id: None,
        });
        assert_eq!(redis_lines[5], "  Invalidation: Redis Pub/Sub + polling");
    }

    #[test]
    fn prepare_volume_cache_runtime_scopes_layout_by_volume_uuid() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let prepared =
            prepare_volume_cache_runtime(temp.path(), "volume-uuid").expect("cache path prepared");

        assert_eq!(prepared.cache_path, temp.path().join("volume-uuid"));
        assert_eq!(
            prepared.cache_path_str,
            prepared.cache_path.to_string_lossy()
        );
        assert_eq!(
            prepared.cache_runtime.layout,
            LocalPayloadLayout::from_cache_root(&prepared.cache_path)
        );
        assert!(prepared.cache_runtime.detection.has_runtime_layout());
    }

    #[test]
    fn prepare_volume_cache_runtime_refuses_newer_index_before_provisioning() {
        use studiofs_cache::runtime::cache_index::INDEX_FORMAT_VERSION;

        let temp = studiofs_test_support::workspace_target_tempdir("newer-cache-");
        let layout = LocalPayloadLayout::from_cache_root(temp.path().join("volume-uuid"));
        std::fs::create_dir_all(&layout.index_dir).unwrap();
        drop(studiofs_cache::runtime::CacheIndex::open(&layout.redb_index_path).unwrap());
        {
            let db = redb::Database::open(&layout.redb_index_path).unwrap();
            let txn = db.begin_write().unwrap();
            txn.open_table(redb::TableDefinition::<&str, u64>::new("counters"))
                .unwrap()
                .insert("index_format_version", INDEX_FORMAT_VERSION + 1)
                .unwrap();
            txn.commit().unwrap();
        }

        let Err(error) = prepare_volume_cache_runtime(temp.path(), "volume-uuid") else {
            panic!("newer cache index was accepted");
        };
        assert!(
            error
                .to_string()
                .starts_with("upgrade_required: local_format_newer"),
            "{error}"
        );
        assert!(
            !marker_verified_record_path(temp.path(), "volume-uuid")
                .try_exists()
                .unwrap()
        );
        assert!(!layout.payload_root.try_exists().unwrap());
    }

    #[test]
    fn snapshot_mount_runtime_does_not_reopen_live_payload_database() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let live = prepare_volume_cache_runtime(temp.path(), "volume-uuid")
            .expect("live cache path prepared");
        let snapshot_path = snapshot_mount_runtime_path(temp.path(), "smount-test-owner");
        let snapshot =
            prepare_local_payload_runtime(&snapshot_path).expect("snapshot cache path prepared");

        assert_ne!(
            live.cache_runtime.layout.redb_index_path, snapshot.layout.redb_index_path,
            "snapshot setup must not reopen the live payload cache database"
        );
        assert!(
            snapshot
                .layout
                .redb_index_path
                .starts_with(temp.path().join("snapshot-v2").join("mount-runtime"))
        );
    }

    #[test]
    fn snapshot_mount_runtime_cleanup_removes_only_ephemeral_tree() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let snapshot_path = snapshot_mount_runtime_path(temp.path(), "smount-test-owner");
        std::fs::create_dir_all(snapshot_path.join("nested")).expect("create snapshot runtime");
        std::fs::write(snapshot_path.join("nested").join("state"), b"state")
            .expect("write snapshot runtime state");

        remove_snapshot_mount_runtime_dir(&snapshot_path).expect("remove snapshot runtime");

        assert!(!snapshot_path.exists());
        assert!(temp.path().exists());
        remove_snapshot_mount_runtime_dir(&snapshot_path).expect("missing runtime is harmless");
    }

    #[test]
    fn snapshot_mount_runtime_guard_cleans_failed_preparation() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let snapshot_path = snapshot_mount_runtime_path(temp.path(), "smount-failed-owner");
        std::fs::create_dir_all(&snapshot_path).expect("create snapshot runtime");

        {
            let _guard = SnapshotMountRuntimeDirGuard::new(Some(snapshot_path.clone()));
        }

        assert!(!snapshot_path.exists());
    }

    #[test]
    fn mount_plan_defaults_to_meta_cache_and_foreground_launch() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let meta_dir = temp.path().join("meta");
        std::fs::create_dir_all(&meta_dir).expect("create meta dir");
        let cli_mount_point = startup_mount_point(&temp);
        let settings_config =
            startup_settings_config(cli_mount_point.to_string(), None, Some("64GB"));
        let mut command = mount_command(
            "projectfs",
            &meta_dir,
            Some(cli_mount_point.to_string()),
            None,
            None,
        );
        command.principal = Some("alice".to_string());
        command.endpoint = Some("127.0.0.1:9000".to_string());

        let plan = MountPlan::resolve(MountRequest {
            command,
            settings_config,
        })
        .expect("mount plan resolved");

        assert_eq!(plan.base_cache_path, meta_dir.join("cache"));
        assert_eq!(plan.cache_size, "64GB");
        assert_eq!(plan.launch_mode, MountLaunchMode::Foreground);
        assert!(plan.run_in_foreground);
        assert!(!plan.read_only_mount);
        assert!(!plan.allow_other_mount, "allow_other must stay opt-in");
        assert_eq!(plan.vfs_config.principal, "alice");
    }

    #[test]
    fn mount_plan_allow_other_prefers_cli_over_saved_default() {
        for (cli, saved, expected) in [
            (None, None, false),
            (None, Some(true), true),
            (Some(true), None, true),
            (Some(false), Some(true), false),
            (Some(true), Some(false), true),
        ] {
            let config = settings::StudioFsConfig {
                allow_other: saved,
                ..Default::default()
            };
            assert_eq!(
                resolve_allow_other_for_mount(&config, cli),
                expected,
                "cli={cli:?} saved={saved:?}"
            );
        }
    }

    #[test]
    fn mount_plan_default_cache_tracks_client_root_metadata_dir() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let root_a = temp.path().join("client-a");
        let root_b = temp.path().join("client-b");

        let cache_a = resolve_default_cache_for_client_root(&root_a, "projectfs");
        let cache_b = resolve_default_cache_for_client_root(&root_b, "projectfs");

        assert_eq!(cache_a, root_a.join("meta").join("projectfs").join("cache"));
        assert_eq!(cache_b, root_b.join("meta").join("projectfs").join("cache"));
        assert_ne!(cache_a, cache_b);
    }

    #[test]
    fn mount_plan_prefers_cli_runtime_settings_over_defaults() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let meta_dir = temp.path().join("meta");
        std::fs::create_dir_all(&meta_dir).expect("create meta dir");
        let configured_cache_dir = temp.path().join("configured-cache");
        let cli_cache_dir = temp.path().join("cli-cache");
        let settings_mount_point = startup_mount_point(&temp);
        #[cfg(not(windows))]
        let cli_mount_point = temp.path().join("cli-mnt").to_string_lossy().into_owned();
        #[cfg(windows)]
        let cli_mount_point = reserve_windows_test_mount_point(&[settings_mount_point.as_str()]);

        let plan = MountPlan::resolve(MountRequest {
            command: mount_command(
                "projectfs",
                &meta_dir,
                Some(cli_mount_point.to_string()),
                Some(cli_cache_dir.clone()),
                Some("96GB"),
            ),
            settings_config: startup_settings_config(
                settings_mount_point.to_string(),
                Some(configured_cache_dir),
                Some("32GB"),
            ),
        })
        .expect("mount plan resolved");

        assert_eq!(plan.base_cache_path, cli_cache_dir);
        assert_eq!(plan.cache_size, "96GB");
        assert_eq!(plan.launch_mode, MountLaunchMode::Foreground);
        assert!(plan.run_in_foreground);
    }

    #[test]
    fn build_mount_config_prefers_public_runtime_tuning_over_env_and_settings() {
        let resolved = build_mount_config_with(
            VfsConfigRaw {
                read_buffer_mb: Some(1024),
                readahead_width: Some(64),
                prefetch_concurrency: Some(32),
                upload_limit: Some(3),
                download_limit: Some(4),
                cache_scrub: Some(false),
                cache_scrub_interval_secs: Some(3600),
                cache_scrub_bytes_per_sec: Some(1024),
                cache_scrub_iops: Some(40),
                ..VfsConfigRaw::default()
            },
            None,
            &PublicRuntimeTuningArgs {
                read_buffer: Some("4GB".to_string()),
                readahead: Some(256),
                prefetch: Some(192),
                upload_limit: Some(17),
                download_limit: Some(29),
                cache_scrub: Some(true),
                cache_scrub_iops: Some(10),
                ..PublicRuntimeTuningArgs::default()
            },
            |mut config| {
                config.read_buffer_mb = Some(2048);
                config.readahead_width = Some(128);
                config.prefetch_concurrency = Some(96);
                config
            },
        )
        .expect("mount config resolved");

        assert_eq!(resolved.vfs_config.read_buffer_mb, 4096);
        assert_eq!(resolved.vfs_config.readahead_width, 256);
        assert_eq!(resolved.vfs_config.prefetch_concurrency, 192);
        assert_eq!(resolved.vfs_config.upload_limit, 17);
        assert_eq!(resolved.vfs_config.download_limit, 29);
        assert!(resolved.vfs_config.cache_scrub);
        assert_eq!(resolved.vfs_config.cache_scrub_interval_secs, 3600);
        assert_eq!(resolved.vfs_config.cache_scrub_bytes_per_sec, 1024);
        assert_eq!(resolved.vfs_config.cache_scrub_iops, 10);
    }

    #[test]
    fn build_mount_config_ignores_removed_upload_delay_inputs() {
        let resolved = build_mount_config_with(
            VfsConfigRaw {
                upload_delay_ms: Some(250),
                ..VfsConfigRaw::default()
            },
            None,
            &PublicRuntimeTuningArgs::default(),
            |mut config| {
                config.upload_delay_ms = Some(1000);
                config
            },
        )
        .expect("mount config resolved");

        assert_eq!(
            resolved.vfs_config.upload_delay_ms,
            VfsConfig::default().upload_delay_ms
        );
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn macos_mount_config_keeps_vfs_readahead_for_cold_s3_reads() {
        let resolved = build_mount_config_with(
            VfsConfigRaw::default(),
            None,
            &PublicRuntimeTuningArgs::default(),
            std::convert::identity,
        )
        .expect("mount config resolved");

        assert!(resolved.vfs_config.readahead_width > 0);
    }

    #[test]
    fn overlay_vfs_env_ignores_upload_delay_env_override() {
        let resolved = overlay_vfs_env_with(VfsConfigRaw::default(), |key| match key {
            "STUDIOFS_UPLOAD_DELAY_MS" => Ok("1500".to_string()),
            _ => Err(std::env::VarError::NotPresent),
        });

        assert_eq!(resolved.upload_delay_ms, None);
    }

    #[test]
    fn overlay_vfs_env_applies_sequential_ram_readahead_overrides() {
        for (expected_key, value, expected) in [
            ("STUDIOFS_SEQUENTIAL_RAM_READAHEAD_BYTES", "0", 0),
            (
                "STUDIOFS_SEQUENTIAL_RAM_READAHEAD_BYTES",
                "8MB",
                8 * 1024 * 1024,
            ),
            ("STUDIOFS_SEQUENTIAL_RAM_READAHEAD_BYTES", " 0 ", 0),
            (
                "STUDIOFS_SEQUENTIAL_RAM_READAHEAD_BYTES",
                "8388608",
                8 * 1024 * 1024,
            ),
            ("STUDIOFS_SEQUENTIAL_RAM_READAHEAD_SHARED_BYTES", "0", 0),
            (
                "STUDIOFS_SEQUENTIAL_RAM_READAHEAD_SHARED_BYTES",
                "8MB",
                8 * 1024 * 1024,
            ),
            ("STUDIOFS_SEQUENTIAL_RAM_READAHEAD_SHARED_BYTES", " 0 ", 0),
            (
                "STUDIOFS_SEQUENTIAL_RAM_READAHEAD_SHARED_BYTES",
                "4194304",
                4 * 1024 * 1024,
            ),
        ] {
            let resolved = overlay_vfs_env_with(VfsConfigRaw::default(), |env_key| {
                if env_key == expected_key {
                    Ok(value.to_string())
                } else {
                    Err(std::env::VarError::NotPresent)
                }
            });

            let actual = if expected_key == "STUDIOFS_SEQUENTIAL_RAM_READAHEAD_BYTES" {
                resolved.sequential_ram_readahead_bytes
            } else {
                resolved.sequential_ram_readahead_shared_bytes
            };
            assert_eq!(actual, Some(expected));
        }
    }

    #[test]
    fn overlay_vfs_env_applies_writer_page_size_override() {
        let resolved = overlay_vfs_env_with(VfsConfigRaw::default(), |key| match key {
            "STUDIOFS_WRITER_PAGE_SIZE_BYTES" => Ok("64KB".to_string()),
            _ => Err(std::env::VarError::NotPresent),
        });

        assert_eq!(resolved.writer_page_size, Some(64 * 1024));
    }

    #[test]
    fn e2e_metadata_poll_switch_disables_background_poll_only_when_explicit() {
        let enabled =
            metadata_background_poll_enabled_with(|_| Err(std::env::VarError::NotPresent));
        let disabled = metadata_background_poll_enabled_with(|key| match key {
            E2E_DISABLE_METADATA_BACKGROUND_POLL_ENV => Ok("1".to_string()),
            _ => Err(std::env::VarError::NotPresent),
        });

        assert!(enabled);
        assert!(!disabled);
    }

    #[test]
    fn mount_plan_rejects_invalid_endpoint() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let meta_dir = temp.path().join("meta");
        std::fs::create_dir_all(&meta_dir).expect("create meta dir");
        let mount_point = startup_mount_point(&temp);
        let mut command = mount_command(
            "projectfs",
            &meta_dir,
            Some(mount_point.to_string()),
            None,
            None,
        );
        command.endpoint = Some("ftp://127.0.0.1:9000".to_string());

        let err = MountPlan::resolve(MountRequest {
            command,
            settings_config: startup_settings_config(mount_point.to_string(), None, Some("64GB")),
        })
        .expect_err("invalid endpoint should fail");

        assert!(err.to_string().contains("invalid S3 endpoint"));
    }

    #[test]
    fn mount_plan_accepts_explicit_http_endpoint_override() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let meta_dir = temp.path().join("meta");
        std::fs::create_dir_all(&meta_dir).expect("create meta dir");
        let mount_point = startup_mount_point(&temp);
        let mut command = mount_command(
            "projectfs",
            &meta_dir,
            Some(mount_point.to_string()),
            None,
            None,
        );
        command.endpoint = Some("http://192.168.1.20:10000".to_string());

        MountPlan::resolve(MountRequest {
            command,
            settings_config: startup_settings_config(mount_point.to_string(), None, Some("64GB")),
        })
        .expect("explicit http endpoint should be accepted");
    }

    #[test]
    fn mount_plan_marks_explicit_live_mount_read_only() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let meta_dir = temp.path().join("meta");
        std::fs::create_dir_all(&meta_dir).expect("create meta dir");
        let mount_point = startup_mount_point(&temp);
        let mut command = mount_command(
            "projectfs",
            &meta_dir,
            Some(mount_point.to_string()),
            None,
            Some("64GB"),
        );
        command.read_only = true;

        let plan = MountPlan::resolve(MountRequest {
            command,
            settings_config: startup_settings_config(mount_point.to_string(), None, Some("64GB")),
        })
        .expect("mount plan resolved");

        assert!(plan.read_only_mount);
    }

    #[test]
    fn mount_meta_session_uses_live_metadata() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let (meta_dir, engine, format_info) = seed_mount_meta_db(&temp, "demo");
        drop(engine);

        let session =
            resolve_mount_meta_session("demo", &meta_dir, None, false).expect("resolve live meta");

        assert!(!session.read_only_mount);
        assert_eq!(session.format_info.uuid, format_info.uuid);
        assert_eq!(
            match session.source {
                MountSource::Live { meta, .. } => meta.get_format_info().expect("meta info").uuid,
                _ => panic!("expected live source"),
            },
            format_info.uuid
        );
    }

    #[test]
    fn mount_meta_session_refuses_unreachable_controller_even_with_local_redb() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-mount-meta-pg-");
        let meta_dir = temp.path().join("meta");
        std::fs::create_dir_all(&meta_dir).expect("create meta dir");
        let db_path = meta_dir.join("demo-pg.db");

        let engine = RedbMetaEngine::open(&db_path).expect("open redb");
        let mut format_info = postgres_format_info("demo-pg");
        format_info.endpoint = "http://127.0.0.1:9000".to_string();
        format_info.metadata.postgres = Some(studiofs_meta::PostgresConfig {
            url: format!(
                "postgres://{}/studiofs",
                std::net::TcpListener::bind("127.0.0.1:0")
                    .unwrap()
                    .local_addr()
                    .unwrap()
            ),
            volume_id: 1,
        });
        engine
            .set_format_info(&format_info)
            .expect("persist pg format info");
        engine.init_root(0, 0).expect("init root");
        drop(engine);

        let error = resolve_mount_meta_session("demo-pg", &meta_dir, None, false)
            .err()
            .expect("mount must require a live controller");
        assert_eq!(
            error.to_string(),
            "metadata controller unavailable; mount refused"
        );
    }

    #[test]
    fn foreground_shutdown_releases_vfs_handles_before_runtime_shutdown() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let (meta_dir, seed_engine, _format_info) = seed_mount_meta_db(&temp, "demo");
        drop(seed_engine);
        let mount_point = startup_mount_point(&temp);
        let settings_config = startup_settings_config(mount_point.to_string(), None, Some("64MB"));
        let command = mount_command(
            "demo",
            &meta_dir,
            Some(mount_point.to_string()),
            None,
            Some("64MB"),
        );
        let backend_events = Arc::new(Mutex::new(Vec::new()));
        let observed_vfs = Arc::new(Mutex::new(std::sync::Weak::new()));
        let observed_vfs_for_backend = observed_vfs.clone();

        let session = MountSession::prepare_with_backend_factory(command, settings_config, || {
            Box::new(FakeBackend {
                events: backend_events,
                fail: false,
                inspect: Some(Arc::new(move |launch| {
                    observe_runtime_shutdown_vfs_for_test(&launch.vfs);
                    *observed_vfs_for_backend.lock().expect("lock observed vfs") =
                        Arc::downgrade(&launch.vfs);
                    Ok(())
                })),
            })
        })
        .expect("prepare foreground mount");

        session.launch().expect("launch fake foreground mount");

        assert!(
            runtime_shutdown_observed_vfs_was_released_for_test(),
            "foreground teardown must release every Arc<StudioVfs> before runtime shutdown"
        );
        assert!(
            observed_vfs
                .lock()
                .expect("lock observed vfs")
                .upgrade()
                .is_none()
        );
        RedbMetaEngine::read_format_info_readonly(meta_dir.join("demo.db"))
            .expect("clean shutdown leaves redb readable by read-only format probe");
    }

    #[test]
    fn mount_vfs_shutdown_retries_admission_timeout() {
        let mut attempts = 0;

        let result = retry_mount_vfs_shutdown(|| {
            attempts += 1;
            if attempts == 1 {
                Err(studiofs_vfs::VfsError::Other(
                    "timed out waiting for admitted VFS mutations before shutdown".into(),
                ))
            } else {
                Ok(())
            }
        });

        assert!(result.is_ok());
        assert_eq!(attempts, 2);
    }

    #[test]
    fn mount_vfs_shutdown_stops_after_admission_retry_limit() {
        let mut attempts = 0;

        let result = retry_mount_vfs_shutdown(|| {
            attempts += 1;
            if attempts <= 5 {
                Err(studiofs_vfs::VfsError::Other(
                    "timed out waiting for admitted VFS mutations before shutdown".into(),
                ))
            } else {
                Ok(())
            }
        });

        let error = result.expect_err("shutdown should stop after its retry limit");
        assert!(error.is_retryable_shutdown_admission_timeout());
        assert_eq!(attempts, 5);
    }

    #[test]
    fn mount_meta_session_applies_endpoint_override_to_runtime_format_info() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let (meta_dir, engine, _) = seed_mount_meta_db(&temp, "demo");
        drop(engine);

        let session =
            resolve_mount_meta_session("demo", &meta_dir, Some("http://127.0.0.1:9000"), false)
                .expect("resolve with endpoint override");

        assert_eq!(session.format_info.endpoint, "http://127.0.0.1:9000");
    }

    #[test]
    fn mount_meta_session_accepts_persisted_explicit_http_endpoint() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let (meta_dir, engine, mut format_info) = seed_mount_meta_db(&temp, "demo");
        format_info.endpoint = "http://192.168.1.20:10000".to_string();
        engine
            .set_format_info(&format_info)
            .expect("set explicit http endpoint");
        drop(engine);

        let session = resolve_mount_meta_session("demo", &meta_dir, None, false)
            .expect("persisted explicit http endpoint should be accepted");

        assert_eq!(session.format_info.endpoint, "http://192.168.1.20:10000");
    }

    #[test]
    fn foreground_preparation_failure_removes_mount_record() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let missing_meta_dir = temp.path().join("missing-meta");
        let mount_point = startup_mount_point(&temp);
        let plan = MountPlan::resolve(MountRequest {
            command: mount_command(
                "demo",
                &missing_meta_dir,
                Some(mount_point.to_string()),
                Some(temp.path().join("cache")),
                Some("64GB"),
            ),
            settings_config: startup_settings_config(mount_point.to_string(), None, Some("64GB")),
        })
        .expect("mount plan resolved");
        let actual_mount_path = plan.actual_mount_path.clone();

        let result = plan.prepare(|| {
            Box::new(FakeBackend {
                events: Arc::new(Mutex::new(Vec::new())),
                fail: false,
                inspect: None,
            })
        });

        assert!(result.is_err(), "missing metadata should fail preparation");
        assert!(
            utils::read_mount_record(&actual_mount_path).is_err(),
            "foreground preparation failure should remove the mount record"
        );
        assert!(!utils::mount_is_active(&actual_mount_path).expect("check mount lock"));
    }

    #[test]
    fn default_mount_backend_matches_platform() {
        let backend = default_mount_backend();
        #[cfg(target_os = "linux")]
        assert_eq!(backend.name(), "libfuse3");
        #[cfg(target_os = "macos")]
        assert_eq!(backend.name(), "macFUSE");
        #[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
        assert_eq!(backend.name(), "unsupported-unix");
        #[cfg(windows)]
        assert_eq!(backend.name(), "WinFSP");
    }

    #[cfg(windows)]
    #[test]
    fn detached_daemon_does_not_keep_launcher_output_open() {
        use std::os::windows::io::AsRawHandle;
        use windows::Win32::Foundation::{GetHandleInformation, HANDLE, HANDLE_FLAG_INHERIT};

        const PROBE: &str = "STUDIOFS_TEST_DAEMON_OUTPUT_PROBE";
        let exe = std::env::current_exe().unwrap();
        if std::env::var_os(PROBE).is_none() {
            let probe = || {
                let mut command = std::process::Command::new(&exe);
                command
                    .args([
                        "detached_daemon_does_not_keep_launcher_output_open",
                        "--nocapture",
                    ])
                    .env(PROBE, "1");
                command
            };
            let piped = probe().output().unwrap();
            assert!(
                piped.status.success(),
                "pipes: {}",
                String::from_utf8_lossy(&piped.stderr)
            );

            // As in `studiofs dashboard > out.txt 2> err.txt`.
            let temp = studiofs_test_support::workspace_target_tempdir("test-");
            let [out, err] = ["out.txt", "err.txt"].map(|name| temp.path().join(name));
            let status = probe()
                .stdout(std::fs::File::create(out).unwrap())
                .stderr(std::fs::File::create(&err).unwrap())
                .status()
                .unwrap();
            assert!(
                status.success(),
                "files: {}",
                String::from_utf8_lossy(&std::fs::read(err).unwrap())
            );
            return;
        }
        let inheritable = || {
            [io::stdout().as_raw_handle(), io::stderr().as_raw_handle()].map(|raw| {
                let mut flags = 0;
                // SAFETY: the test process owns these redirected standard streams.
                unsafe { GetHandleInformation(HANDLE(raw), &mut flags) }.unwrap();
                flags & HANDLE_FLAG_INHERIT.0 != 0
            })
        };
        assert_eq!(inheritable(), [true; 2], "launcher output starts shared");
        configure_windows_daemon(&mut std::process::Command::new(exe)).unwrap();
        assert_eq!(inheritable(), [false; 2], "launcher output is inheritable");
    }

    #[test]
    fn mount_plan_prepare_daemon_skips_foreground_runtime() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let meta_dir = temp.path().join("meta");
        std::fs::create_dir_all(&meta_dir).expect("create meta dir");
        let mount_point = startup_mount_point(&temp);
        let mut command = mount_command(
            "demo",
            &meta_dir,
            Some(mount_point.to_string()),
            None,
            Some("64GB"),
        );
        command.detach = true;

        let prepared = MountPlan::resolve(MountRequest {
            command,
            settings_config: startup_settings_config(mount_point.to_string(), None, Some("64GB")),
        })
        .expect("mount plan resolved")
        .prepare(|| {
            Box::new(FakeBackend {
                events: Arc::new(Mutex::new(Vec::new())),
                fail: false,
                inspect: None,
            })
        })
        .expect("prepare daemon mount");

        assert!(matches!(prepared.plan.launch_mode, MountLaunchMode::Daemon));
        assert!(prepared.foreground.is_none());
        assert!(prepared.format_info.is_none());
    }

    #[test]
    fn wait_for_daemon_mount_record_continues_past_mounted_to_live() {
        let attempts = Arc::new(Mutex::new(0usize));
        let record = wait_for_daemon_mount_record_with(
            "/tmp/demo",
            4242,
            test_record_wait(Duration::from_secs(1)),
            {
                let attempts = attempts.clone();
                move |_| {
                    let mut attempts = attempts.lock().expect("lock attempts");
                    *attempts += 1;
                    if *attempts >= 3 {
                        Ok(utils::MountRecordInfo {
                            record_version: 2,
                            pid: 4242,
                            mount_point: "/tmp/demo".to_string(),
                            volume: "demo".to_string(),
                            cache_path: None,
                            instance_id: Some("test-instance".to_string()),
                            status: if *attempts == 3 {
                                utils::MountRecordStatus::Mounted
                            } else {
                                utils::MountRecordStatus::Live
                            },
                            sync_lifecycle: Some("catching_up".to_string()),
                            diagnostics: None,
                        })
                    } else {
                        Err(anyhow::anyhow!("record not ready"))
                    }
                }
            },
            || Ok(true),
        )
        .expect("daemon record should eventually appear");

        assert_eq!(record.status, utils::MountRecordStatus::Live);
    }

    fn test_record_wait(write_authority_timeout: Duration) -> DaemonRecordWait {
        DaemonRecordWait {
            publish_timeout: Duration::from_secs(1),
            write_authority_timeout,
            poll_interval: Duration::ZERO,
        }
    }

    fn test_mount_record(
        status: utils::MountRecordStatus,
        sync_lifecycle: Option<&str>,
    ) -> utils::MountRecordInfo {
        utils::MountRecordInfo {
            record_version: 2,
            pid: 4242,
            mount_point: "/tmp/demo".to_string(),
            volume: "demo".to_string(),
            cache_path: None,
            instance_id: Some("test-instance".to_string()),
            status,
            sync_lifecycle: sync_lifecycle.map(ToString::to_string),
            diagnostics: None,
        }
    }

    #[test]
    fn wait_for_daemon_mount_record_waits_for_write_authority_after_mount() {
        let reads = Arc::new(Mutex::new(0usize));
        let record = wait_for_daemon_mount_record_with(
            "/tmp/demo",
            4242,
            test_record_wait(Duration::from_secs(60)),
            {
                let reads = reads.clone();
                move |_| {
                    let mut reads = reads.lock().expect("lock reads");
                    *reads += 1;
                    Ok(match *reads {
                        1 => test_mount_record(
                            utils::MountRecordStatus::Mounted,
                            Some("local_ready"),
                        ),
                        2 => test_mount_record(
                            utils::MountRecordStatus::Mounted,
                            Some("catching_up"),
                        ),
                        _ => test_mount_record(utils::MountRecordStatus::Live, Some("live")),
                    })
                }
            },
            || Ok(true),
        )
        .expect("daemon should report live write authority");

        assert_eq!(record.status, utils::MountRecordStatus::Live);
        assert_eq!(*reads.lock().expect("lock reads"), 3);
    }

    #[test]
    fn wait_for_daemon_mount_record_accepts_degraded_without_write_authority_wait() {
        let record = wait_for_daemon_mount_record_with(
            "/tmp/demo",
            4242,
            test_record_wait(Duration::from_secs(60)),
            |_| {
                Ok(test_mount_record(
                    utils::MountRecordStatus::Degraded,
                    Some("degraded"),
                ))
            },
            || Ok(true),
        )
        .expect("degraded mount is a settled state");

        assert_eq!(record.status, utils::MountRecordStatus::Degraded);
    }

    #[test]
    fn wait_for_daemon_mount_record_returns_mounted_after_write_authority_timeout() {
        let record = wait_for_daemon_mount_record_with(
            "/tmp/demo",
            4242,
            test_record_wait(Duration::ZERO),
            |_| {
                Ok(test_mount_record(
                    utils::MountRecordStatus::Mounted,
                    Some("catching_up"),
                ))
            },
            || Ok(true),
        )
        .expect("pending write authority should not fail the mount");

        assert_eq!(record.status, utils::MountRecordStatus::Mounted);
        assert_eq!(record.sync_lifecycle.as_deref(), Some("catching_up"));
    }

    #[test]
    fn wait_for_daemon_mount_record_bounds_wait_when_record_disappears_after_mount() {
        let reads = Arc::new(Mutex::new(0usize));
        let record = wait_for_daemon_mount_record_with(
            "/tmp/demo",
            4242,
            test_record_wait(Duration::from_millis(20)),
            {
                let reads = reads.clone();
                move |_| {
                    let mut reads = reads.lock().expect("lock reads");
                    *reads += 1;
                    if *reads == 1 {
                        Ok(test_mount_record(
                            utils::MountRecordStatus::Mounted,
                            Some("local_ready"),
                        ))
                    } else {
                        Err(anyhow::anyhow!("record removed"))
                    }
                }
            },
            || Ok(true),
        )
        .expect("attached mount should return after the write-authority bound");

        assert_eq!(record.status, utils::MountRecordStatus::Mounted);
        assert_eq!(record.sync_lifecycle.as_deref(), Some("local_ready"));
    }

    #[test]
    fn wait_for_daemon_mount_record_reports_exit_while_awaiting_write_authority() {
        let err = wait_for_daemon_mount_record_with(
            "/tmp/demo",
            4242,
            test_record_wait(Duration::from_secs(60)),
            |_| {
                Ok(test_mount_record(
                    utils::MountRecordStatus::Mounted,
                    Some("local_ready"),
                ))
            },
            || Ok(false),
        )
        .expect_err("dead child should fail while awaiting write authority");

        assert!(
            err.to_string()
                .contains("exited after publishing mount state"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn wait_for_daemon_mount_record_rejects_dead_child_with_starting_record() {
        let err = wait_for_daemon_mount_record_with(
            "/tmp/demo",
            4242,
            test_record_wait(Duration::from_secs(1)),
            |_| {
                Ok(utils::MountRecordInfo {
                    record_version: 2,
                    pid: 4242,
                    mount_point: "/tmp/demo".to_string(),
                    volume: "demo".to_string(),
                    cache_path: None,
                    instance_id: Some("test-instance".to_string()),
                    status: utils::MountRecordStatus::Starting,
                    sync_lifecycle: None,
                    diagnostics: None,
                })
            },
            || Ok(false),
        )
        .expect_err("dead child should fail even with a starting record");

        assert!(
            err.to_string()
                .contains("exited before publishing mount state")
        );
    }

    #[test]
    fn wait_for_daemon_mount_record_errors_when_child_exits_early() {
        let err = wait_for_daemon_mount_record_with(
            "/tmp/demo",
            4242,
            test_record_wait(Duration::from_secs(1)),
            |_| Err(anyhow::anyhow!("record not ready")),
            || Ok(false),
        )
        .expect_err("exited child should fail readiness wait");

        assert!(
            err.to_string()
                .contains("exited before publishing mount state"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn mount_access_daemon_reports_controller_refusals() {
        use studiofs_meta::engine::MetaError;
        for (error, expected) in [
            (
                MetaError::ControllerAccessDenied,
                "access to volume metadata was revoked/denied",
            ),
            (MetaError::Timeout(String::new()), CONTROLLER_UNAVAILABLE),
        ] {
            let error = anyhow::Error::new(error).context("mount failed");
            let fixture =
                studiofs_vfs::contract_harness::ContractVfsFixture::new("daemon-refusal").unwrap();
            let temp = studiofs_test_support::workspace_target_tempdir("test-");
            let claim = startup_mount_point(&temp);
            let point = claim.to_string();
            let lock = utils::try_acquire_mount_lock(&point).unwrap().unwrap();
            lock.persist_record_state(
                &point,
                "demo",
                4242,
                None,
                utils::MountRecordStatus::Starting,
                None,
            )
            .unwrap();
            let monitor =
                MountStatusMonitor::start(fixture.vfs(), point.clone(), lock.instance_id().into())
                    .unwrap();
            monitor.mark_failed(&error);
            drop(monitor);
            let result = wait_for_daemon_mount_record_with(
                &point,
                4242,
                test_record_wait(Duration::from_secs(1)),
                utils::read_mount_record,
                || Ok(false),
            );
            utils::remove_pid_file(&point).unwrap();
            assert_eq!(result.unwrap_err().to_string(), expected);
        }
    }

    #[test]
    fn wait_for_daemon_mount_record_reports_pending_live_child() {
        let mut wait = test_record_wait(Duration::ZERO);
        wait.publish_timeout = Duration::ZERO;
        let err = wait_for_daemon_mount_record_with(
            "/tmp/demo",
            4242,
            wait,
            |_| Ok(test_mount_record(utils::MountRecordStatus::Starting, None)),
            || Ok(true),
        )
        .unwrap_err();
        let error = daemon_startup_error(err, Path::new("daemon.log"));
        let message = format!("{error:?}");
        for detail in [
            "daemon.log",
            "startup still pending",
            "4242",
            "/tmp/demo",
            "status",
            "before retrying",
        ] {
            assert!(message.contains(detail), "{message}");
        }
    }

    #[test]
    fn wait_for_daemon_mount_record_rejects_failed_child_state() {
        let err = wait_for_daemon_mount_record_with(
            "/tmp/demo",
            4242,
            test_record_wait(Duration::from_secs(1)),
            |_| {
                Ok(utils::MountRecordInfo {
                    record_version: 2,
                    pid: 4242,
                    mount_point: "/tmp/demo".to_string(),
                    volume: "demo".to_string(),
                    cache_path: None,
                    instance_id: Some("test-instance".to_string()),
                    status: utils::MountRecordStatus::Failed,
                    sync_lifecycle: None,
                    diagnostics: None,
                })
            },
            || Ok(false),
        )
        .expect_err("failed child state should fail readiness wait");

        assert!(err.to_string().contains("reported failed mount state"));
    }

    #[test]
    fn mount_startup_survives_a_diagnostic_lock_probe() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let claim = startup_mount_point(&temp);
        let point = claim.to_string();
        // A leftover record also sends startup through the stale-record check.
        utils::try_acquire_mount_lock(&point)
            .unwrap()
            .unwrap()
            .persist_record_state(
                &point,
                "demo",
                4242,
                None,
                utils::MountRecordStatus::Mounted,
                None,
            )
            .unwrap();
        let probe = std::fs::File::open(utils::mount_lock_file_path(&point).unwrap()).unwrap();
        probe.lock_shared().unwrap();
        std::thread::scope(|scope| {
            let (done, finished) = std::sync::mpsc::channel();
            let point = &point;
            scope.spawn(move || done.send(acquire_mount_lock(point).map(drop)));
            let early = finished.recv_timeout(Duration::from_millis(20)).ok();
            drop(probe);
            early
                .unwrap_or_else(|| finished.recv_timeout(Duration::from_secs(5)).unwrap())
                .expect("a probe is not a mount");
        });

        let _owner = utils::try_acquire_mount_lock(&point).unwrap().unwrap();
        let error = acquire_mount_lock(&point).err().expect("a real owner");
        assert!(error.to_string().contains("Already mounted"), "{error}");
    }

    #[test]
    fn mount_record_publication_preserves_both_writers() {
        use studiofs_vfs::contract_harness::ContractVfsFixture;

        let fixture = ContractVfsFixture::new("record-publication").unwrap();
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let claim = startup_mount_point(&temp);
        let point = claim.to_string();
        let lock = utils::try_acquire_mount_lock(&point).unwrap().unwrap();
        let path = utils::pid_file_path(&point).unwrap();
        let shared =
            MountStatusMonitor::new_shared(fixture.vfs(), point.clone(), lock.instance_id().into());
        let mut discovery = diagnostics::sample_discovery(1);
        discovery.mount_point = point.clone();
        let initial = serde_json::json!({
            "pid": discovery.pid, "mount_point": point, "volume": discovery.volume,
            "instance_id": lock.instance_id(), "future": {"version": 42}
        });
        utils::write_json_file_atomically(&path, &initial).unwrap();
        let barrier = std::sync::Barrier::new(3);
        let read = || {
            let bytes = std::fs::read(&path).unwrap();
            let record: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(record["instance_id"], lock.instance_id());
            assert_eq!(record["future"]["version"], 42);
        };
        std::thread::scope(|scope| {
            scope.spawn(|| {
                barrier.wait();
                assert!(matches!(
                    MountStatusMonitor::mark_attached(&shared),
                    MountStatusPublishOutcome::Published
                ));
            });
            scope.spawn(|| {
                barrier.wait();
                MountStatusMonitor::publish_discovery(&shared, &discovery).unwrap();
            });
            barrier.wait();
            for _ in 0..32 {
                read();
            }
        });
        read();
        let current = utils::read_mount_record(&point).unwrap();
        let expected = mount_record_state(MountPhase::Attached, shared.vfs.sync_status());
        assert_eq!(current.status, expected.0);
        assert_eq!(current.sync_lifecycle.as_deref(), expected.1);
        assert_eq!(current.diagnostics.as_ref(), Some(&discovery));
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        // A reader that opened the old snapshot must never see a rewrite in place.
        let old = std::fs::File::open(&path).unwrap();
        discovery.auth_token = "rotated-marker".into();
        MountStatusMonitor::publish_discovery(&shared, &discovery).unwrap();
        let previous: utils::MountRecordInfo = serde_json::from_reader(old).unwrap();
        assert_eq!(previous, current);
        assert_eq!(
            utils::read_mount_record(&point)
                .unwrap()
                .diagnostics
                .as_ref(),
            Some(&discovery)
        );

        let mut replacement = initial;
        replacement["instance_id"] = "replacement".into();
        utils::write_json_file_atomically(&path, &replacement).unwrap();
        assert!(MountStatusMonitor::publish_discovery(&shared, &discovery).is_err());
        assert!(
            utils::read_mount_record(&point)
                .unwrap()
                .diagnostics
                .is_none()
        );
        utils::remove_pid_file(&point).unwrap();
    }

    #[test]
    fn mount_record_state_maps_pg_catch_up_without_claiming_live() {
        let (status, lifecycle) = mount_record_state(
            MountPhase::Attached,
            PgSyncStatus::new(
                PgSyncLifecycle::CatchingUp,
                studiofs_meta::engine::MetadataAuthorityStatus::read_only(),
            ),
        );

        assert_eq!(status, utils::MountRecordStatus::Mounted);
        assert_eq!(lifecycle, Some("catching_up"));
    }

    #[test]
    fn prepared_mount_launch_success_invokes_backend_and_removes_pid_file() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let (meta_dir, engine, _) = seed_mount_meta_db(&temp, "demo");
        drop(engine);
        let events = Arc::new(Mutex::new(Vec::new()));
        let mount_point = startup_mount_point(&temp);
        let command = mount_command(
            "demo",
            &meta_dir,
            Some(mount_point.to_string()),
            Some(temp.path().join("cache")),
            Some("64GB"),
        );
        let prepared = MountPlan::resolve(MountRequest {
            command,
            settings_config: startup_settings_config(mount_point.to_string(), None, Some("64GB")),
        })
        .expect("mount plan resolved")
        .prepare(|| {
            Box::new(FakeBackend {
                events: events.clone(),
                fail: false,
                inspect: None,
            })
        })
        .expect("prepare mount");
        let actual_mount_path = prepared.plan.actual_mount_path.clone();

        prepared.launch().expect("launch mount");

        let observed = events.lock().expect("lock events").clone();
        assert_eq!(observed.len(), 1);
        assert!(observed[0].contains("demo"));
        assert!(
            utils::read_pid_file(&actual_mount_path).is_err(),
            "successful launch should remove pid file"
        );
    }

    #[test]
    fn attached_hook_runs_only_for_an_attached_mount() {
        for fail in [false, true] {
            let temp = studiofs_test_support::workspace_target_tempdir("test-");
            let (meta_dir, engine, _) = seed_mount_meta_db(&temp, "demo");
            drop(engine);
            let mount_point = startup_mount_point(&temp);
            let mut prepared = MountPlan::resolve(MountRequest {
                command: mount_command(
                    "demo",
                    &meta_dir,
                    Some(mount_point.to_string()),
                    Some(temp.path().join("cache")),
                    Some("64GB"),
                ),
                settings_config: startup_settings_config(
                    mount_point.to_string(),
                    None,
                    Some("64GB"),
                ),
            })
            .unwrap()
            .prepare(|| {
                Box::new(FakeBackend {
                    events: Arc::default(),
                    fail,
                    inspect: None,
                })
            })
            .unwrap();
            let point = prepared.plan.actual_mount_path.clone();
            let observed = Arc::new(Mutex::new(None));
            let hook = observed.clone();
            prepared.on_attached.push(Box::new(move |unmounted| {
                let status = utils::read_mount_record(&point).unwrap().status;
                let mounted = unmounted.try_recv() == Err(mpsc::TryRecvError::Empty);
                *hook.lock().unwrap() = Some((status, mounted, unmounted));
            }));

            assert_eq!(prepared.launch().is_err(), fail);

            let observed = observed.lock().unwrap().take();
            assert_eq!(observed.is_some(), !fail);
            if let Some((status, mounted, unmounted)) = observed {
                assert_ne!(status, utils::MountRecordStatus::Starting);
                assert!(mounted);
                assert_eq!(unmounted.try_recv(), Err(mpsc::TryRecvError::Disconnected));
            }
        }
    }

    #[test]
    fn prepared_mount_launch_failure_removes_foreground_record() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let (meta_dir, engine, _) = seed_mount_meta_db(&temp, "demo");
        drop(engine);
        let events = Arc::new(Mutex::new(Vec::new()));
        let mount_point = startup_mount_point(&temp);
        let prepared = MountPlan::resolve(MountRequest {
            command: mount_command(
                "demo",
                &meta_dir,
                Some(mount_point.to_string()),
                Some(temp.path().join("cache")),
                Some("64GB"),
            ),
            settings_config: startup_settings_config(mount_point.to_string(), None, Some("64GB")),
        })
        .expect("mount plan resolved")
        .prepare(|| {
            Box::new(FakeBackend {
                events: events.clone(),
                fail: true,
                inspect: None,
            })
        })
        .expect("prepare mount");
        let actual_mount_path = prepared.plan.actual_mount_path.clone();

        let err = prepared.launch().expect_err("backend error should surface");

        assert!(err.to_string().contains("FakeBackend error: boom"));
        assert_eq!(events.lock().expect("lock events").len(), 1);
        assert!(
            utils::read_mount_record(&actual_mount_path).is_err(),
            "foreground backend failure should remove the mount record"
        );
        assert!(!utils::mount_is_active(&actual_mount_path).expect("check mount lock"));
    }

    #[test]
    fn mount_access_daemon_removes_record_after_attached_backend_exits_with_error() {
        struct AttachedBackend;
        impl MountBackend for AttachedBackend {
            fn name(&self) -> &'static str {
                "AttachedBackend"
            }
            fn serve(&self, launch: BackendLaunch) -> io::Result<()> {
                (launch.mount_ready_callback)();
                Err(io::Error::other("detached"))
            }
        }

        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let (meta_dir, engine, _) = seed_mount_meta_db(&temp, "demo");
        drop(engine);
        let mount_point = startup_mount_point(&temp);
        let mut prepared = MountPlan::resolve(MountRequest {
            command: mount_command(
                "demo",
                &meta_dir,
                Some(mount_point.to_string()),
                Some(temp.path().join("cache")),
                Some("64GB"),
            ),
            settings_config: startup_settings_config(mount_point.to_string(), None, Some("64GB")),
        })
        .unwrap()
        .prepare(|| Box::new(AttachedBackend))
        .unwrap();
        // Exercise the daemon child without spawning a process or changing its environment.
        prepared.plan.command.detach = true;
        let point = prepared.plan.actual_mount_path.clone();
        let error = prepared.launch().unwrap_err();
        assert!(
            error
                .to_string()
                .contains("AttachedBackend error: detached")
        );
        assert!(!utils::pid_file_path(&point).unwrap().exists());
        assert!(!utils::mount_is_active(&point).unwrap());
    }

    #[test]
    fn failed_mount_record_is_retained_only_for_detached_processes() {
        assert!(should_retain_failed_mount_record(true, false));
        assert!(should_retain_failed_mount_record(false, true));
        assert!(!should_retain_failed_mount_record(false, false));
    }

    #[test]
    fn mount_runtime_guard_removes_critical_artifacts_when_backend_panics() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let (meta_dir, engine, _) = seed_mount_meta_db(&temp, "demo");
        drop(engine);
        let mount_point = startup_mount_point(&temp);
        let prepared = MountPlan::resolve(MountRequest {
            command: mount_command(
                "demo",
                &meta_dir,
                Some(mount_point.to_string()),
                Some(temp.path().join("cache")),
                Some("64GB"),
            ),
            settings_config: startup_settings_config(mount_point.to_string(), None, Some("64GB")),
        })
        .expect("mount plan resolved")
        .prepare(|| Box::new(PanicBackend))
        .expect("prepare mount");
        let actual_mount_path = prepared.plan.actual_mount_path.clone();

        let panic_result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| prepared.launch()));

        assert!(panic_result.is_err(), "backend panic should propagate");
        assert!(
            utils::read_pid_file(&actual_mount_path).is_err(),
            "panic cleanup should remove the mount record"
        );
        assert!(
            !utils::mount_is_active(&actual_mount_path).expect("check mount lock"),
            "panic cleanup should release the mount lock"
        );
    }

    #[test]
    fn mount_runtime_guard_continues_after_mount_record_cleanup_failure() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let (meta_dir, engine, _) = seed_mount_meta_db(&temp, "demo");
        drop(engine);
        let mount_point = startup_mount_point(&temp);
        let prepared = MountPlan::resolve(MountRequest {
            command: mount_command(
                "demo",
                &meta_dir,
                Some(mount_point.to_string()),
                Some(temp.path().join("cache")),
                Some("64GB"),
            ),
            settings_config: startup_settings_config(mount_point.to_string(), None, Some("64GB")),
        })
        .expect("mount plan resolved")
        .prepare(|| {
            Box::new(FakeBackend {
                events: Arc::new(Mutex::new(Vec::new())),
                fail: false,
                inspect: None,
            })
        })
        .expect("prepare mount");
        let actual_mount_path = prepared.plan.actual_mount_path.clone();
        let pid_path = utils::pid_file_path(&actual_mount_path).expect("pid path");
        let mut guard = MountRuntimeGuard::new(prepared);
        guard
            .prepared
            .write_pid_file()
            .expect("persist mount record");

        std::fs::remove_file(&pid_path).expect("remove mount record before fault injection");
        std::fs::create_dir(&pid_path).expect("replace mount record with directory");

        let cleanup_error = guard
            .cleanup_with_record_removal(true)
            .expect("mount record cleanup failure should be returned");
        let pid_path_removed = std::fs::remove_dir(&pid_path).is_ok();

        assert!(
            cleanup_error.to_string().contains("mount record removal"),
            "unexpected cleanup error: {cleanup_error:#}"
        );
        assert!(
            pid_path_removed,
            "test fault-injection directory must be removed"
        );
    }

    #[test]
    fn cleanup_errors_keep_first_and_run_later_steps() {
        let mut first_error = None;
        let mut events = Vec::new();

        events.push("first");
        record_cleanup_error(
            &mut first_error,
            "first cleanup",
            Err(anyhow::anyhow!("first failure")),
        );
        events.push("second");
        record_cleanup_error(
            &mut first_error,
            "second cleanup",
            Err(anyhow::anyhow!("second failure")),
        );

        assert_eq!(events, ["first", "second"]);
        let error = first_error.expect("first cleanup error");
        assert!(error.to_string().contains("first cleanup"));
        assert!(
            error
                .chain()
                .any(|cause| cause.to_string() == "first failure")
        );
        assert!(
            !error
                .chain()
                .any(|cause| cause.to_string() == "second failure")
        );
    }

    #[test]
    fn cleanup_error_does_not_replace_original_mount_error() {
        let error = finish_mount_result(
            Err(anyhow::anyhow!("backend failure")),
            Some(anyhow::anyhow!("VFS shutdown failure")),
        )
        .expect_err("backend error should remain an error");

        assert!(
            error
                .chain()
                .any(|cause| cause.to_string() == "backend failure")
        );
        assert!(error.to_string().contains("VFS shutdown failure"));
    }

    #[test]
    fn guard_mount_pid_file_with_keeps_current_process_pid_file() {
        let removed = Arc::new(Mutex::new(Vec::new()));
        guard_mount_pid_file_with(
            "/tmp/demo",
            4242,
            |_| Ok((4242, "demo".to_string(), String::new())),
            {
                let removed = removed.clone();
                move |path| {
                    removed.lock().expect("lock removed").push(path.to_string());
                    Ok(())
                }
            },
            |_| Ok(true),
        )
        .expect("current pid should be accepted");

        assert!(
            removed.lock().expect("lock removed").is_empty(),
            "current pid entry should not be removed"
        );
    }

    #[test]
    fn guard_mount_pid_file_with_cleans_stale_record_when_lock_is_not_held() {
        let removed = Arc::new(Mutex::new(Vec::new()));
        guard_mount_pid_file_with(
            "/tmp/demo",
            7777,
            |_| Ok((4242, "demo".to_string(), String::new())),
            {
                let removed = removed.clone();
                move |path| {
                    removed.lock().expect("lock removed").push(path.to_string());
                    Ok(())
                }
            },
            |_| Ok(false),
        )
        .expect("stale record should be cleaned up");

        assert_eq!(
            removed.lock().expect("lock removed").clone(),
            vec!["/tmp/demo".to_string()]
        );
    }

    #[test]
    fn prepared_mount_launch_publishes_live_diagnostics_and_supports_attach() {
        let _guard = diagnostics::lock_diagnostics_test_mutex();
        let _investigation_guard = lock_investigation_test_mutex();
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let store_dir = temp.path().join("investigations-store");
        set_test_store_base_dir(Some(&store_dir));
        struct ResetInvestigationStoreDir;
        impl Drop for ResetInvestigationStoreDir {
            fn drop(&mut self) {
                set_test_store_base_dir(None);
            }
        }
        let _reset_store_dir = ResetInvestigationStoreDir;
        let (meta_dir, engine, _) = seed_mount_meta_db(&temp, "demo");
        drop(engine);
        let events = Arc::new(Mutex::new(Vec::new()));
        let persisted_run_id = Arc::new(Mutex::new(None::<String>));
        #[cfg(windows)]
        let mount_point = reserve_windows_test_mount_point(&[]);
        #[cfg(not(windows))]
        let mount_point = temp
            .path()
            .join("diag-mount")
            .to_string_lossy()
            .into_owned();
        let persisted_run_id_for_inspect = persisted_run_id.clone();
        let inspect: BackendInspect = Arc::new(move |launch| {
            let discovery = diagnostics::discover_local_sessions()
                .expect("discover local sessions")
                .into_iter()
                .find(|session| session.mount_point == launch.mount_point)
                .expect("live diagnostics session for mounted volume");
            let client = diagnostics::LocalDiagnosticsClient::new(discovery.clone());
            let session = launch
                .runtime_handle
                .block_on(client.session_info())
                .expect("read session identity");
            assert_eq!(session.volume, "demo");
            assert_eq!(session.bridge, "FakeBackend");
            assert_eq!(session.mount_point, launch.mount_point);
            assert_eq!(session.pid, std::process::id());
            assert!(!session.read_only);

            let health = launch
                .runtime_handle
                .block_on(client.health())
                .expect("read session health");
            assert!(health.generated_unix_ms > 0);
            assert!(health.write_path.generated_unix_ms > 0);

            let runtime_snapshot = launch
                .runtime_handle
                .block_on(client.runtime_snapshot())
                .expect("read runtime snapshot");
            assert_eq!(runtime_snapshot.schema_version, 2);
            assert_eq!(
                runtime_snapshot.upload.pending_uploads,
                health.upload.pending_uploads
            );
            assert!(
                runtime_snapshot.cache.state.transit_memory.budget_bytes > 0,
                "runtime snapshot should include cache-state transit budget"
            );

            let recent_events = launch
                .runtime_handle
                .block_on(client.recent_events(Some(8)))
                .expect("read recent runtime events");
            assert!(
                recent_events.len() <= 8,
                "recent events must respect the requested bound"
            );

            let first_lease = launch
                .runtime_handle
                .block_on(client.acquire_controller("test-client-a", Duration::from_millis(100)))
                .expect("acquire first controller lease");
            assert_eq!(first_lease.client_name, "test-client-a");

            let competing_client = diagnostics::LocalDiagnosticsClient::new(discovery);
            let conflict = launch
                .runtime_handle
                .block_on(
                    competing_client
                        .try_acquire_controller("test-client-b", Duration::from_millis(100)),
                )
                .expect_err("second controller should be rejected before expiry");
            assert!(
                conflict.code == "controller_busy",
                "unexpected controller conflict: {conflict:#}"
            );

            let takeover_deadline = std::time::Instant::now() + Duration::from_secs(3);
            let takeover = loop {
                match launch.runtime_handle.block_on(
                    competing_client
                        .try_acquire_controller("test-client-b", Duration::from_millis(100)),
                ) {
                    Ok(lease) => break lease,
                    Err(error)
                        if error.code == "controller_busy"
                            && std::time::Instant::now() < takeover_deadline =>
                    {
                        std::thread::sleep(Duration::from_millis(25));
                    }
                    Err(error) => panic!(
                        "controller should become available after expiry, last error: {error:#}"
                    ),
                }
            };
            let renewed = launch
                .runtime_handle
                .block_on(
                    competing_client.renew_controller(&takeover.lease_id, Duration::from_secs(30)),
                )
                .expect("renew controller lease");
            assert_eq!(renewed.lease_id, takeover.lease_id);
            assert!(
                renewed.expires_unix_ms >= takeover.expires_unix_ms,
                "renewal should extend or preserve expiry"
            );

            let case = launch
                .runtime_handle
                .block_on(competing_client.create_case(
                    &renewed.lease_id,
                    "Benchmark copy slowdown",
                    Some("Copy stalls after warmup".to_string()),
                    Some("benchmark".to_string()),
                    Some("artist workstation".to_string()),
                ))
                .expect("create investigation case");
            let run = launch
                .runtime_handle
                .block_on(competing_client.create_run(
                    &renewed.lease_id,
                    &case.id,
                    Some("copy-pass-1".to_string()),
                ))
                .expect("create investigation run");
            let safe_action = launch
                .runtime_handle
                .block_on(competing_client.invoke_safe_action(
                    &renewed.lease_id,
                    &run.id,
                    diagnostics::SafeDebugActionRequest::LightweightSelfCheck {
                        actor: Some("studiofs-dev-mcp".to_string()),
                        reason: Some("verify live action surface".to_string()),
                    },
                ))
                .expect("invoke safe debug action");
            assert!(safe_action.loud);
            assert_eq!(
                safe_action.action,
                diagnostics::SafeDebugActionKind::LightweightSelfCheck
            );
            let profiling_status = launch
                .runtime_handle
                .block_on(competing_client.profiling_status())
                .expect("read profiling status");
            assert_eq!(
                profiling_status.max_duration_ms,
                diagnostics::MAX_PROFILE_WINDOW_DURATION_MS
            );
            assert!(
                profiling_status
                    .supported_presets
                    .contains(&DiagnosticsPreset::Balanced)
            );
            let profiling_window = launch
                .runtime_handle
                .block_on(competing_client.start_profiling_window(
                    &renewed.lease_id,
                    &run.id,
                    diagnostics::StartProfilingWindowRequest {
                        capture_mode: ProfilingCaptureMode::WallBlocking,
                        preset: DiagnosticsPreset::Balanced,
                        budget: diagnostics::ProfilingBudget {
                            duration_ms: 500,
                            sample_rate_hz: Some(99),
                        },
                    },
                ))
                .expect("start profiling window");
            let final_window = if profiling_window.status == ProfilingWindowStatus::Running {
                launch
                    .runtime_handle
                    .block_on(
                        competing_client
                            .stop_profiling_window(&renewed.lease_id, &profiling_window.window_id),
                    )
                    .expect("stop profiling window")
            } else {
                profiling_window
            };
            assert_eq!(final_window.status, ProfilingWindowStatus::Completed);
            assert_eq!(
                final_window
                    .artifact
                    .as_ref()
                    .map(|artifact| artifact.kind.as_str()),
                Some("wall_blocking_summary")
            );
            launch
                .runtime_handle
                .block_on(competing_client.append_timeline_entry(
                    &renewed.lease_id,
                    &run.id,
                    NewTimelineEntry {
                        source: TimelineEntrySource::Cli,
                        kind: TimelineEntryKind::Marker,
                        title: "start copy".to_string(),
                        body: Some("Started manual copy flow".to_string()),
                        actor: Some("developer".to_string()),
                        reason: Some("begin workload".to_string()),
                    },
                ))
                .expect("append cli marker");
            launch
                .runtime_handle
                .block_on(competing_client.append_timeline_entry(
                    &renewed.lease_id,
                    &run.id,
                    NewTimelineEntry {
                        source: TimelineEntrySource::Mcp,
                        kind: TimelineEntryKind::Anomaly,
                        title: "cache miss burst".to_string(),
                        body: Some("Observed a foreground-read spike".to_string()),
                        actor: Some("studiofs-dev-mcp".to_string()),
                        reason: Some("operator observation".to_string()),
                    },
                ))
                .expect("append mcp note");
            *persisted_run_id_for_inspect
                .lock()
                .expect("lock persisted run id") = Some(run.id);
            Ok(())
        });

        let prepared = MountPlan::resolve(MountRequest {
            command: mount_command(
                "demo",
                &meta_dir,
                Some(mount_point.to_string()),
                Some(temp.path().join("cache")),
                Some("64GB"),
            ),
            settings_config: startup_settings_config(mount_point.to_string(), None, Some("64GB")),
        })
        .expect("mount plan resolved")
        .prepare(|| {
            Box::new(FakeBackend {
                events: events.clone(),
                fail: false,
                inspect: Some(inspect.clone()),
            })
        })
        .expect("prepare mount");
        let actual_mount_path = prepared.plan.actual_mount_path.clone();

        prepared.launch().expect("launch mount");
        assert_eq!(events.lock().expect("lock events").len(), 1);

        let run_id = persisted_run_id
            .lock()
            .expect("lock persisted run id")
            .clone()
            .expect("persisted run id");
        let persisted_run = InvestigationStore::new(store_dir)
            .load_run(&run_id)
            .expect("load run after shutdown");
        assert!(!persisted_run.session_id.is_empty());
        assert_eq!(persisted_run.fingerprint.bridge, "FakeBackend");
        assert_eq!(
            persisted_run.fingerprint.runtime_configuration.mount_point,
            actual_mount_path
        );
        assert_eq!(persisted_run.timeline.len(), 3);
        assert_eq!(persisted_run.timeline[0].kind, TimelineEntryKind::Action);
        assert_eq!(persisted_run.timeline[0].source, TimelineEntrySource::Mcp);
        assert_eq!(persisted_run.timeline[1].source, TimelineEntrySource::Cli);
        assert_eq!(persisted_run.timeline[2].source, TimelineEntrySource::Mcp);
        assert_eq!(persisted_run.profiling_windows.len(), 1);
        assert_eq!(
            persisted_run.profiling_windows[0].status,
            ProfilingWindowStatus::Completed
        );
        assert_eq!(
            persisted_run.profiling_windows[0]
                .artifact
                .as_ref()
                .map(|artifact| artifact.kind.as_str()),
            Some("wall_blocking_summary")
        );
    }

    #[test]
    fn prepared_mount_launch_fails_open_when_diagnostics_start_fails() {
        let _guard = diagnostics::lock_diagnostics_test_mutex();
        diagnostics::set_test_start_failure(Some("synthetic diagnostics startup failure"));
        struct ResetDiagnosticsFailure;
        impl Drop for ResetDiagnosticsFailure {
            fn drop(&mut self) {
                diagnostics::set_test_start_failure(None);
            }
        }
        let _reset = ResetDiagnosticsFailure;

        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let (meta_dir, engine, _) = seed_mount_meta_db(&temp, "demo");
        drop(engine);
        let events = Arc::new(Mutex::new(Vec::new()));
        #[cfg(windows)]
        let mount_point = reserve_windows_test_mount_point(&[]);
        #[cfg(not(windows))]
        let mount_point = temp
            .path()
            .join("diag-fail-open")
            .to_string_lossy()
            .into_owned();
        let prepared = MountPlan::resolve(MountRequest {
            command: mount_command(
                "demo",
                &meta_dir,
                Some(mount_point.to_string()),
                Some(temp.path().join("cache")),
                Some("64GB"),
            ),
            settings_config: startup_settings_config(mount_point.to_string(), None, Some("64GB")),
        })
        .expect("mount plan resolved")
        .prepare(|| {
            Box::new(FakeBackend {
                events: events.clone(),
                fail: false,
                inspect: None,
            })
        })
        .expect("prepare mount");

        prepared
            .launch()
            .expect("mount launch should survive diagnostics startup failure");
        assert_eq!(events.lock().expect("lock events").len(), 1);
    }

    #[tokio::test]
    async fn mount_marker_guard_handles_writable_and_read_only_modes() {
        let raw = opendal::Operator::new(opendal::services::Memory::default()).unwrap();
        let make_format = |uuid: &str| {
            FormatInfo::new(
                "demo".into(),
                uuid.into(),
                studiofs_meta::FormatInfoDataStore {
                    endpoint: "https://storage.example".into(),
                    bucket: "bucket-demo".into(),
                    access_key: "ak-principal-token-123".into(),
                    secret_key: "sk-secret-token-456".into(),
                    region: "us-east-1".into(),
                },
                4,
            )
            .unwrap()
        };

        let vol_a = make_format("uuid-a");
        let vol_b = make_format("uuid-b");
        let store_a = studiofs_data::DataStore::with_operator_for_test(
            &DataStoreConfig::from(&vol_a),
            raw.clone(),
        )
        .unwrap();
        let store_b = studiofs_data::DataStore::with_operator_for_test(
            &DataStoreConfig::from(&vol_b),
            raw.clone(),
        )
        .unwrap();

        let meta_dir = studiofs_test_support::workspace_target_tempdir("mount-marker-");

        // Read-only mount on a legacy volume without marker succeeds and does not write a marker or local record.
        verify_mount_volume_marker(&store_a, &vol_a, true, meta_dir.path(), true)
            .await
            .expect("read-only mount must accept missing marker");
        assert_eq!(store_a.read_volume_marker().await.unwrap(), None);
        assert_eq!(
            read_marker_verified_record(meta_dir.path(), &vol_a.name),
            None
        );

        // Writable mount claims the missing marker automatically and writes the local verification record.
        verify_mount_volume_marker(&store_a, &vol_a, false, meta_dir.path(), true)
            .await
            .expect("writable mount should claim missing marker");
        assert_eq!(
            store_a.read_volume_marker().await.unwrap().unwrap().uuid,
            "uuid-a"
        );
        assert_eq!(
            read_marker_verified_record(meta_dir.path(), &vol_a.name),
            Some(MarkerVerifiedRecord::for_format(&vol_a))
        );
        let raw_record =
            std::fs::read_to_string(marker_verified_record_path(meta_dir.path(), &vol_a.name))
                .expect("local verification record must exist");
        assert!(!raw_record.contains("access_key"), "{raw_record}");
        assert!(!raw_record.contains("secret_key"), "{raw_record}");
        assert!(!raw_record.contains(&vol_a.access_key), "{raw_record}");
        assert!(!raw_record.contains(&vol_a.secret_key), "{raw_record}");
        assert!(raw_record.contains("principal_fingerprint"), "{raw_record}");

        // Both writable and read-only mounts accept their own marker.
        verify_mount_volume_marker(&store_a, &vol_a, false, meta_dir.path(), true)
            .await
            .expect("writable mount should accept own marker");
        verify_mount_volume_marker(&store_a, &vol_a, true, meta_dir.path(), true)
            .await
            .expect("read-only mount should accept own marker");

        // Both writable and read-only mounts refuse a foreign marker.
        let err_rw = verify_mount_volume_marker(&store_b, &vol_b, false, meta_dir.path(), true)
            .await
            .expect_err("writable mount must refuse foreign marker");
        assert!(err_rw.to_string().contains("uuid-a"), "{err_rw}");
        let err_ro = verify_mount_volume_marker(&store_b, &vol_b, true, meta_dir.path(), true)
            .await
            .expect_err("read-only mount must refuse foreign marker");
        assert!(err_ro.to_string().contains("uuid-a"), "{err_ro}");
    }

    #[test]
    fn mount_volume_marker_decision_matrix_enforces_local_first_and_verification() {
        let format = FormatInfo::new(
            "demo".into(),
            "uuid-1".into(),
            studiofs_meta::schema::FormatInfoDataStore {
                endpoint: "https://s3.example.test".into(),
                bucket: "bucket-a".into(),
                access_key: "ak".into(),
                secret_key: "sk".into(),
                region: "us-east-1".into(),
            },
            4,
        )
        .unwrap();
        let foreign = studiofs_data::VolumeMarker {
            uuid: "uuid-other".into(),
            name: "demo".into(),
            backend: studiofs_data::VolumeMarkerBackend::Postgres,
        };

        // Verified always proceeds and records.
        for read_only in [false, true] {
            for has_record in [false, true] {
                assert_eq!(
                    decide_mount_volume_marker(
                        MountMarkerProbeOutcome::Verified,
                        &format,
                        read_only,
                        has_record,
                    ),
                    MountMarkerDecision::ProceedAndRecord
                );
            }
        }

        // Missing on read-only proceeds without writing a record.
        assert_eq!(
            decide_mount_volume_marker(
                MountMarkerProbeOutcome::MissingOnReadOnly,
                &format,
                true,
                false,
            ),
            MountMarkerDecision::Proceed
        );

        // Foreign and malformed markers always refuse, even on read-only or with a matching record.
        for read_only in [false, true] {
            for has_record in [false, true] {
                assert!(matches!(
                    decide_mount_volume_marker(
                        MountMarkerProbeOutcome::Foreign(foreign.clone()),
                        &format,
                        read_only,
                        has_record,
                    ),
                    MountMarkerDecision::Refuse(msg) if msg.contains("uuid-other")
                ));
                assert!(matches!(
                    decide_mount_volume_marker(
                        MountMarkerProbeOutcome::Invalid("bad json".into()),
                        &format,
                        read_only,
                        has_record,
                    ),
                    MountMarkerDecision::Refuse(msg) if msg.contains("bad json")
                ));
            }
        }

        // Timeout and S3 errors (retryable or non-retryable like 403 PermissionDenied):
        for outcome_fn in [
            || MountMarkerProbeOutcome::TimedOut,
            || MountMarkerProbeOutcome::ProbeError("transient network error".into()),
            || MountMarkerProbeOutcome::ProbeError("PermissionDenied (403)".into()),
        ] {
            // Read-only mount always warns and continues regardless of record.
            for has_record in [false, true] {
                assert!(matches!(
                    decide_mount_volume_marker(outcome_fn(), &format, true, has_record),
                    MountMarkerDecision::WarnAndProceed(_)
                ));
            }
            // Writable mount with matching local record warns and continues (local-first).
            assert!(matches!(
                decide_mount_volume_marker(outcome_fn(), &format, false, true),
                MountMarkerDecision::WarnAndProceed(_)
            ));
            // Writable mount without matching local record refuses and asks operator to retry.
            assert!(matches!(
                decide_mount_volume_marker(outcome_fn(), &format, false, false),
                MountMarkerDecision::Refuse(msg) if msg.contains("retry once S3 is reachable")
            ));
        }

        // Record equality checks all four fields (uuid, endpoint, bucket, principal_fingerprint).
        let base = MarkerVerifiedRecord::for_format(&format);
        let mut same_principal = format.clone();
        same_principal.secret_key = "sk-rotated-only".into();
        assert_eq!(base, MarkerVerifiedRecord::for_format(&same_principal));

        let mut diff_uuid = format.clone();
        diff_uuid.uuid = "uuid-2".into();
        assert_ne!(base, MarkerVerifiedRecord::for_format(&diff_uuid));

        let mut diff_endpoint = format.clone();
        diff_endpoint.endpoint = "https://other.example.test".into();
        assert_ne!(base, MarkerVerifiedRecord::for_format(&diff_endpoint));

        let mut diff_bucket = format.clone();
        diff_bucket.bucket = "bucket-b".into();
        assert_ne!(base, MarkerVerifiedRecord::for_format(&diff_bucket));

        let mut diff_access_key = format.clone();
        diff_access_key.access_key = "ak-other-tenant".into();
        assert_ne!(base, MarkerVerifiedRecord::for_format(&diff_access_key));
    }
}
