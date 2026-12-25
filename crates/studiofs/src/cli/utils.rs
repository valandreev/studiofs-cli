use anyhow::{Context, Result, anyhow};
use serde::{Deserialize, Serialize};
use std::ffi::OsString;
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;
use uuid::Uuid;

pub(crate) const CLIENT_ROOT_ENV: &str = "STUDIOFS_CLIENT_ROOT";

/// Only for StudioFS state. The mode applies to newly created components,
/// leaving existing directories and their contents alone.
pub(crate) fn create_private_dir_all(path: &Path) -> io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.recursive(true).create(path)
}

pub(crate) fn private_file_options() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.write(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options
}

pub(crate) fn open_private_lock(path: &Path) -> io::Result<File> {
    private_file_options()
        .read(true)
        .create(true)
        .truncate(false)
        .open(path)
}

pub(crate) fn get_client_root() -> Result<PathBuf> {
    get_client_root_with(|key| std::env::var_os(key))
}

fn get_client_root_with<F>(read_var: F) -> Result<PathBuf>
where
    F: FnOnce(&str) -> Option<OsString>,
{
    get_client_root_with_home(read_var, home::home_dir)
}

pub(super) fn get_client_root_with_home<F, H>(read_var: F, home_dir: H) -> Result<PathBuf>
where
    F: FnOnce(&str) -> Option<OsString>,
    H: FnOnce() -> Option<PathBuf>,
{
    if let Some(root) = read_var(CLIENT_ROOT_ENV) {
        return normalize_client_root(PathBuf::from(root));
    }

    let home = home_dir().ok_or_else(|| anyhow!("Could not find home directory"))?;
    let root = home.join(".studiofs");
    std::path::absolute(&root)
        .with_context(|| format!("resolve default client root '{}'", root.display()))
}

fn normalize_client_root(root: PathBuf) -> Result<PathBuf> {
    if root.as_os_str().is_empty() {
        return Err(anyhow!("{CLIENT_ROOT_ENV} must not be empty when set"));
    }

    std::path::absolute(&root)
        .with_context(|| format!("resolve {CLIENT_ROOT_ENV} '{}'", root.display()))
}

pub(crate) fn validate_volume_name(name: &str) -> Result<()> {
    // Enforce the same component boundary on every host, including Windows aliases.
    if name.is_empty()
        || name.len() > 255
        || name.ends_with(['.', ' '])
        || name.contains(['/', '\\', ':'])
        || name.chars().any(char::is_control)
    {
        anyhow::bail!(
            "invalid volume name: use one directory name (up to 255 UTF-8 bytes) without separators, colons, control characters, or a trailing dot or space"
        );
    }
    Ok(())
}

/// Check the local header before using its name or ID as a managed path component.
pub(super) fn validate_local_volume(
    name: &str,
    format: &studiofs_meta::FormatInfo,
) -> Result<(), studiofs_meta::MetaError> {
    if format.name != name
        || validate_volume_name(name).is_err()
        || !studiofs_data::store::is_valid_volume_marker_uuid(&format.uuid)
    {
        return Err(studiofs_meta::MetaError::Storage(
            "local volume identity is invalid or does not match the requested volume".into(),
        ));
    }
    Ok(())
}

pub(crate) fn default_meta_dir_in_client_root(
    client_root: &Path,
    volume_name: &str,
) -> Result<PathBuf> {
    validate_volume_name(volume_name)?;
    Ok(client_root.join("meta").join(volume_name))
}

pub(crate) fn mounts_dir_in_client_root(client_root: &Path) -> PathBuf {
    client_root.join("mounts")
}

fn logs_dir_in_client_root(client_root: &Path) -> PathBuf {
    client_root.join("logs")
}

pub(crate) fn mount_record_path_in_mounts_dir(
    mounts_dir: &Path,
    mount_point: &str,
    extension: &str,
) -> PathBuf {
    let mut stem = sanitize_mount_point(&normalize_mount_point(mount_point));
    // A deep mount point would exceed the one-component limit (ENAMETOOLONG); keep a
    // readable prefix plus a digest of the full name so long paths stay distinct.
    // NTFS counts UTF-16 units, so a non-ASCII name that fits there must keep its old name.
    #[cfg(windows)]
    let name_len = |name: &str| name.encode_utf16().count();
    #[cfg(not(windows))]
    let name_len = str::len;
    if name_len(&stem) + 1 + extension.len() > MAX_MOUNT_RECORD_FILE_NAME_BYTES {
        use sha2::{Digest, Sha256};
        let digest = hex::encode(&Sha256::digest(stem.as_bytes())[..8]);
        let keep = MAX_MOUNT_RECORD_FILE_NAME_BYTES - extension.len() - digest.len() - 2;
        stem = format!("{}-{digest}", &stem[..stem.floor_char_boundary(keep)]);
    }
    mounts_dir.join(format!("{stem}.{extension}"))
}

/// Common per-component file name limit (Linux/macOS `NAME_MAX`, NTFS 255 units).
const MAX_MOUNT_RECORD_FILE_NAME_BYTES: usize = 255;

pub fn get_default_meta_dir(volume_name: &str) -> Result<PathBuf> {
    default_meta_dir_in_client_root(&get_client_root()?, volume_name)
}

// ─── Mount / PID management ─────────────────────────────────────────────────

/// Turn a mount-point path into a filesystem-safe identifier.
/// `Z:` → `z`, `/mnt/studio` → `mnt_studio`.
pub fn sanitize_mount_point(mp: &str) -> String {
    let s = mp
        .replace(['\\', '/', ':'], "_")
        .trim_matches('_')
        .to_lowercase();
    if s.is_empty() { "root".to_string() } else { s }
}

#[cfg(windows)]
pub fn normalize_mount_point(mp: &str) -> String {
    const PREFIX: &str = r"\\?\";
    let without_prefix = mp.strip_prefix(PREFIX).unwrap_or(mp);
    if let Some(unc_tail) = without_prefix.strip_prefix("UNC\\") {
        return format!(r"\\{unc_tail}");
    }
    without_prefix.to_string()
}

#[cfg(not(windows))]
pub fn normalize_mount_point(mp: &str) -> String {
    mp.to_string()
}

/// `<client-root>/mounts/`, defaulting to `~/.studiofs/mounts/`.
pub fn get_mounts_dir() -> Result<PathBuf> {
    let dir = mounts_dir_in_client_root(&get_client_root()?);
    create_private_dir_all(&dir)?;
    Ok(dir)
}

/// `<client-root>/logs/`, defaulting to `~/.studiofs/logs/`.
pub fn get_logs_dir() -> Result<PathBuf> {
    let dir = logs_dir_in_client_root(&get_client_root()?);
    create_private_dir_all(&dir)?;
    Ok(dir)
}

const MOUNT_RECORD_VERSION: u32 = 2;

fn default_mount_record_version() -> u32 {
    MOUNT_RECORD_VERSION
}

/// Lifecycle state persisted in a mount record.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MountRecordStatus {
    /// The child owns the mount lock but native attach has not completed.
    #[default]
    Starting,
    /// The native mount is attached while metadata synchronization may continue.
    Mounted,
    /// The native mount and metadata synchronization are live.
    Live,
    /// The native mount remains usable with degraded synchronization.
    Degraded,
    /// Mount preparation or serving failed.
    Failed,
}

impl std::fmt::Display for MountRecordStatus {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Starting => "starting",
            Self::Mounted => "mounted",
            Self::Live => "live",
            Self::Degraded => "degraded",
            Self::Failed => "failed",
        })
    }
}

/// JSON state shared by a foreground mount child and detached parent.
#[derive(Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct MountRecordInfo<Status = MountRecordStatus> {
    #[serde(default = "default_mount_record_version")]
    pub record_version: u32,
    pub pid: u32,
    #[serde(default)]
    pub mount_point: String,
    #[serde(default)]
    pub volume: String,
    #[serde(default)]
    pub cache_path: Option<String>,
    #[serde(default)]
    pub instance_id: Option<String>,
    /// Local/native lifecycle state used by the detached handshake.
    #[serde(default)]
    pub status: Status,
    /// PostgreSQL synchronization lifecycle, when known.
    #[serde(default)]
    pub sync_lifecycle: Option<String>,
    /// Local diagnostics endpoint and authentication material, when published.
    #[serde(default)]
    pub diagnostics: Option<crate::diagnostics::LocalDiagnosticsDiscovery>,
}

impl std::fmt::Debug for MountRecordInfo {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MountRecordInfo")
            .field("record_version", &self.record_version)
            .field("pid", &self.pid)
            .field("mount_point", &self.mount_point)
            .field("volume", &self.volume)
            .field("cache_path", &self.cache_path)
            .field("instance_id", &self.instance_id)
            .field("status", &self.status)
            .field("sync_lifecycle", &self.sync_lifecycle)
            .field(
                "diagnostics",
                &self.diagnostics.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum MountRecordUpdateError {
    #[error("mount record instance changed for '{mount_point}'")]
    InstanceChanged { mount_point: String },
    #[error("mount record not found for '{mount_point}'")]
    NotFound { mount_point: String },
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

pub(crate) struct MountLockGuard {
    lock_file: File,
    instance_id: String,
}

impl MountLockGuard {
    pub(crate) fn instance_id(&self) -> &str {
        &self.instance_id
    }

    pub(crate) fn persist_record_state(
        &self,
        mount_point: &str,
        volume: &str,
        pid: u32,
        cache_path: Option<&Path>,
        status: MountRecordStatus,
        sync_lifecycle: Option<&str>,
    ) -> Result<()> {
        write_mount_record_with_cache_and_instance(
            mount_point,
            volume,
            pid,
            cache_path,
            Some(self.instance_id()),
            status,
            sync_lifecycle,
        )
    }
}

impl Drop for MountLockGuard {
    fn drop(&mut self) {
        let _ = self.lock_file.unlock();
    }
}

/// Full path to the JSON mount record for a given mount point.
pub fn pid_file_path(mount_point: &str) -> Result<PathBuf> {
    let dir = get_mounts_dir()?;
    Ok(mount_record_path_in_mounts_dir(&dir, mount_point, "json"))
}

/// Full path to the lifecycle lock file for a given mount point.
pub(crate) fn mount_lock_file_path(mount_point: &str) -> Result<PathBuf> {
    let dir = get_mounts_dir()?;
    Ok(mount_record_path_in_mounts_dir(&dir, mount_point, "lock"))
}

fn open_mount_lock_file(mount_point: &str) -> Result<File> {
    let path = mount_lock_file_path(mount_point)?;
    Ok(open_private_lock(&path)?)
}

fn try_acquire_mount_lock_file(lock_file: File) -> Result<Option<File>> {
    match lock_file.try_lock() {
        Ok(()) => Ok(Some(lock_file)),
        Err(std::fs::TryLockError::WouldBlock) => Ok(None),
        Err(std::fs::TryLockError::Error(error)) => Err(error.into()),
    }
}

/// Status readers (dashboard, tray, Doctor) hold the lifecycle lock for an
/// instant to learn whether a mount owns it. A mount holds it until it exits,
/// so only contention that outlasts this wait means another owner.
const LOCK_PROBE_GRACE: Duration = Duration::from_millis(500);
const LOCK_PROBE_RETRY: Duration = Duration::from_millis(5);

pub(crate) fn acquire_lock_file_after_probes(
    lock_file: &File,
    mut pause: impl FnMut(Duration),
) -> Result<bool> {
    let deadline = std::time::Instant::now() + LOCK_PROBE_GRACE;
    loop {
        match lock_file.try_lock() {
            Ok(()) => return Ok(true),
            Err(std::fs::TryLockError::WouldBlock) if std::time::Instant::now() < deadline => {
                pause(LOCK_PROBE_RETRY);
            }
            Err(std::fs::TryLockError::WouldBlock) => return Ok(false),
            Err(std::fs::TryLockError::Error(error)) => return Err(error.into()),
        }
    }
}

fn mount_lock_guard(lock_file: File) -> MountLockGuard {
    MountLockGuard {
        lock_file,
        instance_id: Uuid::new_v4().to_string(),
    }
}

pub(crate) fn try_acquire_mount_lock(mount_point: &str) -> Result<Option<MountLockGuard>> {
    let lock_file = open_mount_lock_file(mount_point)?;
    Ok(try_acquire_mount_lock_file(lock_file)?.map(mount_lock_guard))
}

/// For mount startup: `None` means a real owner, not a passing status probe.
pub(crate) fn acquire_mount_lock_after_probes(mount_point: &str) -> Result<Option<MountLockGuard>> {
    let lock_file = open_mount_lock_file(mount_point)?;
    Ok(
        acquire_lock_file_after_probes(&lock_file, std::thread::sleep)?
            .then(|| mount_lock_guard(lock_file)),
    )
}

pub(crate) fn mount_is_active(mount_point: &str) -> Result<bool> {
    let Some(lock_guard) = try_acquire_mount_lock(mount_point)? else {
        return Ok(true);
    };
    drop(lock_guard);
    Ok(false)
}

fn write_mount_record_with_cache_and_instance(
    mount_point: &str,
    volume: &str,
    pid: u32,
    cache_path: Option<&Path>,
    instance_id: Option<&str>,
    status: MountRecordStatus,
    sync_lifecycle: Option<&str>,
) -> Result<()> {
    let path = pid_file_path(mount_point)?;
    let record = MountRecordInfo {
        record_version: MOUNT_RECORD_VERSION,
        pid,
        mount_point: mount_point.to_string(),
        volume: volume.to_string(),
        cache_path: cache_path.map(|path| path.to_string_lossy().into_owned()),
        instance_id: instance_id.map(str::to_string),
        status,
        sync_lifecycle: sync_lifecycle.map(str::to_string),
        diagnostics: None,
    };
    write_json_file_atomically(&path, &record)
}

/// Backoff before each retry of a replacement that Windows rejected because
/// another process still holds the destination open.
const FILE_REPLACE_RETRY_DELAYS: [Duration; 4] = [
    Duration::from_millis(10),
    Duration::from_millis(25),
    Duration::from_millis(50),
    Duration::from_millis(100),
];

pub(super) fn write_json_file_atomically(
    path: &Path,
    value: &(impl Serialize + ?Sized),
) -> Result<()> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    // Create and rename through std: tempfile's Windows create/persist pass raw paths to
    // Win32 and fail past MAX_PATH, while std adds the `\\?\` long-path prefix.
    let mut temporary = tempfile::Builder::new()
        .make_in(parent, |candidate| {
            private_file_options().create_new(true).open(candidate)
        })
        .with_context(|| format!("create temporary file near '{}'", path.display()))?;
    {
        let mut writer = io::BufWriter::new(temporary.as_file_mut());
        serde_json::to_writer_pretty(&mut writer, value)
            .with_context(|| format!("serialize temporary file for '{}'", path.display()))?;
        writer
            .flush()
            .with_context(|| format!("flush temporary file for '{}'", path.display()))?;
    }
    temporary
        .as_file()
        .sync_all()
        .with_context(|| format!("sync temporary file for '{}'", path.display()))?;
    // Closes the handle; the guard still removes the temporary file on failure.
    let mut temporary = temporary.into_temp_path();
    let mut retry_delays = FILE_REPLACE_RETRY_DELAYS.iter();
    loop {
        match std::fs::rename(&temporary, path) {
            Ok(()) => {
                temporary.disable_cleanup(true);
                return Ok(());
            }
            Err(error) => {
                let delay = retry_delays
                    .next()
                    .filter(|_| is_retryable_file_replace_error(&error));
                let Some(delay) = delay else {
                    return Err(error)
                        .with_context(|| format!("replace file '{}'", path.display()));
                };
                std::thread::sleep(*delay);
            }
        }
    }
}

fn is_retryable_file_replace_error(error: &io::Error) -> bool {
    #[cfg(windows)]
    {
        matches!(
            error.kind(),
            io::ErrorKind::PermissionDenied | io::ErrorKind::WouldBlock
        ) || matches!(error.raw_os_error(), Some(5 | 32))
    }
    #[cfg(not(windows))]
    {
        let _ = error;
        false
    }
}

pub(crate) fn update_mount_record_status(
    mount_point: &str,
    expected_instance_id: &str,
    status: MountRecordStatus,
    sync_lifecycle: Option<&str>,
) -> std::result::Result<(), MountRecordUpdateError> {
    let path = pid_file_path(mount_point).map_err(MountRecordUpdateError::Other)?;
    update_mount_record_status_at(
        &path,
        mount_point,
        expected_instance_id,
        status,
        sync_lifecycle,
    )
}

fn update_mount_record_status_at(
    path: &Path,
    mount_point: &str,
    expected_instance_id: &str,
    status: MountRecordStatus,
    sync_lifecycle: Option<&str>,
) -> std::result::Result<(), MountRecordUpdateError> {
    update_mount_record_at(path, mount_point, expected_instance_id, |record| {
        record.status = status;
        record.sync_lifecycle = sync_lifecycle.map(str::to_string);
    })
}

// Preserve extension fields even when the current client does not understand them.
#[derive(Default, Serialize, Deserialize)]
pub(crate) struct MountRecordDocument {
    #[serde(flatten)]
    pub(crate) info: MountRecordInfo,
    #[serde(flatten)]
    pub(crate) extra: serde_json::Map<String, serde_json::Value>,
}

impl std::fmt::Debug for MountRecordDocument {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MountRecordDocument")
            .field("record_version", &self.info.record_version)
            .field("pid", &self.info.pid)
            .field("has_diagnostics", &self.info.diagnostics.is_some())
            .finish_non_exhaustive()
    }
}

/// The monitor holds its publication lock across this entire transaction.
pub(super) fn update_mount_record_at(
    path: &Path,
    mount_point: &str,
    expected_instance_id: &str,
    update: impl FnOnce(&mut MountRecordInfo),
) -> std::result::Result<(), MountRecordUpdateError> {
    let mut record = read_mount_record_for_update(path, mount_point)?;
    if record.info.instance_id.as_deref() != Some(expected_instance_id) {
        return Err(MountRecordUpdateError::InstanceChanged {
            mount_point: mount_point.to_string(),
        });
    }
    update(&mut record.info);
    write_json_file_atomically(path, &record).map_err(MountRecordUpdateError::Other)
}

pub(super) fn is_snapshot_runtime(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with("smount-"))
        && path
            .parent()
            .is_some_and(|parent| parent.ends_with("snapshot-v2/mount-runtime"))
}

// Live cache roots end in the volume UUID, including read-only live mounts.
pub(super) fn is_live_session(session: &crate::diagnostics::LocalDiagnosticsDiscovery) -> bool {
    let path = Path::new(&session.cache_path);
    !session.volume_uuid.is_empty()
        && !is_snapshot_runtime(path)
        && path.file_name().and_then(|name| name.to_str()) == Some(&session.volume_uuid)
}

pub(super) fn live_mount_discovery(
    volume: &str,
) -> Result<Option<crate::diagnostics::LocalDiagnosticsDiscovery>> {
    let Some(record) = active_mount_record_matching(volume, true, |record| {
        !record
            .cache_path
            .as_deref()
            .is_some_and(|path| is_snapshot_runtime(Path::new(path)))
    })?
    else {
        return Ok(None);
    };
    let discovery = record
        .diagnostics
        .ok_or_else(super::snapshot::diagnostics_unavailable)?;
    if discovery.volume != volume
        || !is_live_session(&discovery)
        || discovery.pid != record.pid
        || discovery.mount_point != record.mount_point
        || record.cache_path.as_ref() != Some(&discovery.cache_path)
    {
        return Err(super::snapshot::diagnostics_unavailable());
    }
    Ok(Some(discovery))
}

pub(crate) fn active_mount_record_for_volume(volume: &str) -> Result<Option<MountRecordInfo>> {
    active_mount_record_matching(volume, false, |_| true)
}

fn active_mount_record_matching(
    volume: &str,
    unique: bool,
    accept: impl Fn(&MountRecordInfo) -> bool,
) -> Result<Option<MountRecordInfo>> {
    let mut found = None;
    let mounts_dir = get_mounts_dir()?;
    for entry in std::fs::read_dir(mounts_dir)? {
        let entry = match entry {
            Ok(entry) => entry,
            Err(_) => continue,
        };
        if entry.path().extension().and_then(|value| value.to_str()) != Some("json") {
            continue;
        }
        let data = match std::fs::read(entry.path()) {
            Ok(data) => data,
            Err(_) => continue,
        };
        let record = match serde_json::from_slice::<MountRecordInfo>(&data) {
            Ok(record) if record.volume == volume => record,
            _ => continue,
        };
        if mount_record_is_active_candidate(&record)
            && accept(&record)
            && mount_is_active(&record.mount_point)?
        {
            if !unique {
                return Ok(Some(record));
            }
            if found.replace(record).is_some() {
                anyhow::bail!("multiple active live mounts for volume '{volume}'");
            }
        }
    }
    Ok(found)
}

fn mount_record_is_active_candidate(record: &MountRecordInfo) -> bool {
    matches!(
        record.status,
        MountRecordStatus::Mounted | MountRecordStatus::Live | MountRecordStatus::Degraded
    ) || (record.instance_id.is_none() && record.status == MountRecordStatus::Starting)
}

/// Read PID file → `(pid, mount_point, volume)`.
pub fn read_pid_file(mount_point: &str) -> Result<(u32, String, String)> {
    let record = read_mount_record(mount_point)?;
    Ok((record.pid, record.mount_point, record.volume))
}

pub(crate) fn read_mount_record(mount_point: &str) -> Result<MountRecordInfo> {
    let normalized = normalize_mount_point(mount_point);
    let path = pid_file_path(&normalized)?;
    let data = std::fs::read_to_string(&path)
        .with_context(|| format!("No mount found for '{mount_point}'. Is it mounted?"))?;
    parse_mount_record(&data, &normalized)
}

fn read_mount_record_for_update(
    path: &Path,
    mount_point: &str,
) -> std::result::Result<MountRecordDocument, MountRecordUpdateError> {
    let data = std::fs::read_to_string(path).map_err(|error| {
        if error.kind() == io::ErrorKind::NotFound {
            MountRecordUpdateError::NotFound {
                mount_point: mount_point.to_string(),
            }
        } else {
            MountRecordUpdateError::Other(
                anyhow::Error::new(error)
                    .context(format!("read mount record '{}'", path.display())),
            )
        }
    })?;
    let mut document: MountRecordDocument = serde_json::from_str(&data)
        .context("corrupt mount record PID file")
        .map_err(MountRecordUpdateError::Other)?;
    apply_mount_record_defaults(&mut document.info, &normalize_mount_point(mount_point));
    Ok(document)
}

fn parse_mount_record(data: &str, normalized_mount_point: &str) -> Result<MountRecordInfo> {
    let mut record: MountRecordInfo =
        serde_json::from_str(data).context("corrupt mount record PID file")?;
    apply_mount_record_defaults(&mut record, normalized_mount_point);
    Ok(record)
}

fn apply_mount_record_defaults(record: &mut MountRecordInfo, normalized_mount_point: &str) {
    if record.mount_point.is_empty() {
        record.mount_point = normalized_mount_point.to_string();
    }
    if record.volume.is_empty() {
        record.volume = "unknown".to_string();
    }
}

/// Remove PID file if it exists.
pub fn remove_pid_file(mount_point: &str) -> Result<()> {
    let path = pid_file_path(&normalize_mount_point(mount_point))?;
    remove_pid_file_path(&path)
}

pub(crate) fn remove_inactive_pid_file(mount_point: &str) -> Result<()> {
    let path = pid_file_path(&normalize_mount_point(mount_point))?;
    remove_pid_file_if_unlocked(&path, open_mount_lock_file(mount_point)?)
}

fn remove_pid_file_if_unlocked(path: &Path, lock_file: File) -> Result<()> {
    if !acquire_lock_file_after_probes(&lock_file, std::thread::sleep)? {
        anyhow::bail!("mount lifecycle lock is held; leaving mount record intact");
    }
    // Hold the lock through deletion so a new mount cannot publish its record here.
    remove_pid_file_path(path)
}

#[cfg(windows)]
pub fn is_drive_root(path: &str) -> bool {
    let bytes = path.as_bytes();
    if bytes.len() < 2 {
        return false;
    }

    if !(bytes[0].is_ascii_alphabetic() && bytes[1] == b':') {
        return false;
    }

    if bytes.len() == 2 {
        return true;
    }

    if bytes.len() == 3 && (bytes[2] == b'\\' || bytes[2] == b'/') {
        return true;
    }

    false
}

/// Named-event identifier used on Windows for graceful external shutdown.
#[cfg(any(windows, test))]
pub fn shutdown_event_name(mount_point: &str) -> String {
    let sanitized = sanitize_mount_point(&normalize_mount_point(mount_point));
    format!("Local\\StudioFS_{sanitized}")
}

#[cfg(unix)]
pub(super) fn send_unix_signal(pid: u32, signal: libc::c_int) -> io::Result<()> {
    checked_unix_signal(pid, signal, |pid, signal| {
        // SAFETY: Only positive, representable process IDs reach kill, never group selectors.
        if unsafe { libc::kill(pid, signal) } == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    })
}

#[cfg(unix)]
fn checked_unix_signal(
    pid: u32,
    signal: libc::c_int,
    kill: impl FnOnce(libc::pid_t, libc::c_int) -> io::Result<()>,
) -> io::Result<()> {
    let pid = i32::try_from(pid)
        .ok()
        .filter(|&pid| pid > 0)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid Unix PID"))?;
    kill(pid, signal)
}

#[cfg(unix)]
fn unix_process_running(pid: u32, signal: impl FnOnce(u32, libc::c_int) -> io::Result<()>) -> bool {
    match signal(pid, 0) {
        Ok(()) => true,
        Err(error) => error.raw_os_error() == Some(libc::EPERM),
    }
}

/// Check whether a process with the given PID is still alive.
pub fn is_process_running(pid: u32) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};

        unsafe extern "system" {
            fn OpenProcess(
                dwDesiredAccess: u32,
                bInheritHandle: i32,
                dwProcessId: u32,
            ) -> *mut core::ffi::c_void;
            fn WaitForSingleObject(hHandle: *mut core::ffi::c_void, dwMilliseconds: u32) -> u32;
        }
        const SYNCHRONIZE: u32 = 0x0010_0000;
        const WAIT_TIMEOUT: u32 = 258;
        // SAFETY: `OpenProcess` returns a nullable handle for the PID; null means process unavailable.
        let handle = unsafe { OpenProcess(SYNCHRONIZE, 0, pid) };
        if handle.is_null() {
            false
        } else {
            // SAFETY: `handle` is a valid process handle returned by OpenProcess and is owned here.
            let handle = unsafe { OwnedHandle::from_raw_handle(handle) };
            // SAFETY: The owned process handle has SYNCHRONIZE access and remains open during the wait.
            matches!(
                unsafe { WaitForSingleObject(handle.as_raw_handle(), 0) },
                WAIT_TIMEOUT
            )
        }
    }

    #[cfg(unix)]
    {
        unix_process_running(pid, send_unix_signal)
    }
}

// ─── PID-file helpers that accept an explicit directory ──────────────────────
// These variants allow unit tests to use a temp directory instead of the client root.

/// Write a PID file into the given directory.
#[cfg(test)]
pub fn write_pid_file_in(
    dir: &std::path::Path,
    mount_point: &str,
    volume: &str,
    pid: u32,
) -> Result<()> {
    let sanitized = sanitize_mount_point(mount_point);
    let path = dir.join(format!("{sanitized}.json"));
    let record = MountRecordInfo {
        record_version: MOUNT_RECORD_VERSION,
        pid,
        mount_point: mount_point.to_string(),
        volume: volume.to_string(),
        cache_path: None,
        instance_id: None,
        status: MountRecordStatus::Starting,
        sync_lifecycle: None,
        diagnostics: None,
    };
    write_json_file_atomically(&path, &record)
}

/// Read a PID file from the given directory.
#[cfg(test)]
pub fn read_pid_file_in(dir: &std::path::Path, mount_point: &str) -> Result<(u32, String, String)> {
    let sanitized = sanitize_mount_point(&normalize_mount_point(mount_point));
    let path = dir.join(format!("{sanitized}.json"));
    let data = std::fs::read_to_string(&path)
        .map_err(|_| anyhow!("No mount found for '{mount_point}'."))?;
    let v: serde_json::Value = serde_json::from_str(&data)?;
    let pid = v["pid"]
        .as_u64()
        .ok_or_else(|| anyhow!("corrupt PID file"))? as u32;
    let mp = v["mount_point"].as_str().unwrap_or(mount_point).to_string();
    let vol = v["volume"].as_str().unwrap_or("unknown").to_string();
    Ok((pid, mp, vol))
}

/// Remove PID file from the given directory.
#[cfg(test)]
pub fn remove_pid_file_in(dir: &std::path::Path, mount_point: &str) -> Result<()> {
    let sanitized = sanitize_mount_point(mount_point);
    let path = dir.join(format!("{sanitized}.json"));
    remove_pid_file_path(&path)
}

fn remove_pid_file_path(path: &std::path::Path) -> Result<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Format a suggested cleanup command for the user based on the current OS.
pub fn format_cleanup_command(name: &str) -> String {
    #[cfg(windows)]
    {
        format!("studiofs.exe destroy {name} --local")
    }
    #[cfg(not(windows))]
    {
        format!("studiofs destroy {name} --local")
    }
}

// ─── Byte formatting utilities ───────────────────────────────────────────────

const BINARY_UNIT_DIVISOR: f64 = 1024.0;

/// Format a binary value (bytes) with appropriate unit (B, KiB, MiB, GiB, etc.)
fn format_binary_value(mut value: f64) -> (f64, &'static str) {
    let units = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    let mut unit = units[0];
    for next_unit in units.iter().skip(1) {
        if value < BINARY_UNIT_DIVISOR {
            break;
        }
        value /= BINARY_UNIT_DIVISOR;
        unit = next_unit;
    }
    (value, unit)
}

/// Format bytes as a human-readable string without space between number and unit.
/// Examples: "512B", "1.5KiB", "2.0MiB", "1.0GiB"
pub fn format_bytes(bytes: u64) -> String {
    let (value, unit) = format_binary_value(bytes as f64);
    if unit == "B" {
        format!("{value:.0}{unit}")
    } else {
        format!("{value:.1}{unit}")
    }
}

/// Format throughput (bytes per second) as a human-readable string.
/// Examples: "512B/s", "1.5KiB/s", "2.0MiB/s"
pub fn format_throughput(bytes_per_sec: f64) -> String {
    let (value, unit) = format_binary_value(bytes_per_sec.max(0.0));
    if unit == "B" {
        format!("{value:.0}{unit}/s")
    } else {
        format!("{value:.2}{unit}/s")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;

    #[test]
    fn rustcrypto_mount_record_suffix() {
        let stem = "a".repeat(300);
        let path =
            super::mount_record_path_in_mounts_dir(std::path::Path::new("mounts"), &stem, "pid");
        assert!(path.to_str().unwrap().ends_with("-9835fa6bf4e20a9b.pid"));
    }

    #[test]
    fn volume_name_rejects_control_characters() {
        for name in [
            "line\nbreak",
            "carriage\rreturn",
            "tab\tname",
            "escape\u{1b}[31m",
            "c1\u{85}",
        ] {
            assert!(validate_volume_name(name).is_err(), "accepted {name:?}");
        }
    }

    #[test]
    fn volume_name_enforces_snapshot_byte_limit_without_normalizing_unicode() {
        for name in ["a".repeat(255), format!("{}a", "é".repeat(127))] {
            assert!(validate_volume_name(&name).is_ok());
        }
        for name in ["a".repeat(256), "é".repeat(128)] {
            assert!(validate_volume_name(&name).is_err());
        }
    }

    #[test]
    fn metadata_path_rejects_unsafe_volume_names() {
        for name in [
            "",
            ".",
            "..",
            "/tmp/outside",
            "../outside",
            "a/b",
            "a\\b",
            r"C:\outside",
            "C:outside",
            r"\outside",
            r"\\server\share",
            r"\\?\C:\outside",
            r"\\.\C:",
            "volume:stream",
            "bad\0name",
            ".. ",
            ". ",
            "volume.",
            "volume ",
        ] {
            assert!(
                default_meta_dir_in_client_root(Path::new("client-root"), name).is_err(),
                "accepted {name:?}"
            );
            assert!(get_default_meta_dir(name).is_err(), "accepted {name:?}");
        }
    }

    #[test]
    fn metadata_path_preserves_valid_volume_names() {
        let root = Path::new("client-root");
        for name in [
            "projectfs",
            "My volume",
            "Том даних",
            "映像 データ",
            " a",
            "a..b",
        ] {
            let path = default_meta_dir_in_client_root(root, name).expect("valid name");
            assert_eq!(path, root.join("meta").join(name));
            assert_eq!(path.file_name(), Some(std::ffi::OsStr::new(name)));
        }
    }

    #[test]
    fn client_root_absent_preserves_home_studiofs_metadata_layout() {
        let home = home::home_dir().expect("home dir");
        let expected_root =
            std::path::absolute(home.join(".studiofs")).expect("absolute default client root");

        let root = get_client_root_with(|_| None).expect("default client root");
        let meta_dir = default_meta_dir_in_client_root(&root, "projectfs").expect("valid name");

        assert_eq!(root, expected_root);
        assert_eq!(meta_dir, expected_root.join("meta").join("projectfs"));
    }

    #[test]
    fn client_root_absent_normalizes_default_home_to_absolute_path() {
        let relative_home = std::path::PathBuf::from("relative-home");
        let root = get_client_root_with_home(|_| None, || Some(relative_home.clone()))
            .expect("default client root");

        assert!(root.is_absolute());
        assert_eq!(
            root,
            std::path::absolute(relative_home.join(".studiofs")).expect("absolute path")
        );
    }

    #[test]
    fn client_root_env_scopes_metadata_mounts_and_logs() {
        let temp = studiofs_test_support::workspace_target_tempdir("test-");
        let configured_root = temp.path().join("client-a");
        let root = get_client_root_with(|_| Some(configured_root.clone().into_os_string()))
            .expect("client root");
        let mounts_dir = mounts_dir_in_client_root(&root);

        assert_eq!(
            default_meta_dir_in_client_root(&root, "projectfs").expect("valid name"),
            root.join("meta").join("projectfs")
        );
        assert_eq!(mounts_dir, root.join("mounts"));
        assert_eq!(logs_dir_in_client_root(&root), root.join("logs"));
        assert_eq!(
            mount_record_path_in_mounts_dir(&mounts_dir, "Z:", "json"),
            root.join("mounts").join("z.json")
        );
        assert_eq!(
            mount_record_path_in_mounts_dir(&mounts_dir, "Z:", "lock"),
            root.join("mounts").join("z.lock")
        );
    }

    #[test]
    fn client_root_env_normalizes_relative_value_to_absolute_path() {
        let root = get_client_root_with(|_| Some(OsString::from("relative-client-root")))
            .expect("client root");

        assert!(root.is_absolute());
        assert_eq!(
            root,
            std::path::absolute("relative-client-root").expect("absolute path")
        );
    }

    #[test]
    fn client_root_env_rejects_empty_value() {
        let error = get_client_root_with(|_| Some(OsString::new()))
            .expect_err("empty client root rejected");

        assert!(error.to_string().contains(CLIENT_ROOT_ENV));
    }

    // ── sanitize_mount_point ─────────────────────────────────────────────

    #[test]
    fn sanitize_windows_drive_letter() {
        assert_eq!(sanitize_mount_point("Z:"), "z");
    }

    #[test]
    fn sanitize_windows_drive_letter_with_backslash() {
        assert_eq!(sanitize_mount_point("Z:\\"), "z");
    }

    #[test]
    fn sanitize_unix_absolute_path() {
        assert_eq!(sanitize_mount_point("/mnt/studio"), "mnt_studio");
    }

    #[test]
    fn sanitize_unix_nested_path() {
        assert_eq!(
            sanitize_mount_point("/home/user/mount/data"),
            "home_user_mount_data"
        );
    }

    #[test]
    fn sanitize_empty_string() {
        assert_eq!(sanitize_mount_point(""), "root");
    }

    #[test]
    fn sanitize_just_separators() {
        assert_eq!(sanitize_mount_point("///"), "root");
    }

    #[cfg(windows)]
    #[test]
    fn normalize_mount_point_removes_nt_extended_prefix() {
        assert_eq!(
            normalize_mount_point(r"\\?\C:\Users\valen\studiofs\test"),
            r"C:\Users\valen\studiofs\test"
        );
    }

    #[cfg(windows)]
    #[test]
    fn normalize_mount_point_unc_extended_prefix() {
        assert_eq!(
            normalize_mount_point(r"\\?\UNC\server\share\vol"),
            r"\\server\share\vol"
        );
    }

    // ── shutdown_event_name ──────────────────────────────────────────────

    #[test]
    fn event_name_for_drive_letter() {
        let name = shutdown_event_name("Z:");
        assert_eq!(name, "Local\\StudioFS_z");
    }

    #[test]
    fn event_name_for_unix_path() {
        let name = shutdown_event_name("/mnt/studio");
        assert_eq!(name, "Local\\StudioFS_mnt_studio");
    }

    // ── PID file round-trip (using temp dir) ─────────────────────────────

    #[test]
    fn pid_file_write_read_remove() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let mp = "T:";
        write_pid_file_in(tmp.path(), mp, "testvol", 12345).unwrap();

        let (pid, read_mp, vol) = read_pid_file_in(tmp.path(), mp).unwrap();
        assert_eq!(pid, 12345);
        assert_eq!(read_mp, "T:");
        assert_eq!(vol, "testvol");

        remove_pid_file_in(tmp.path(), mp).unwrap();
        assert!(read_pid_file_in(tmp.path(), mp).is_err());
    }

    #[test]
    fn pid_file_overwrite() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let mp = "/mnt/x";
        write_pid_file_in(tmp.path(), mp, "vol1", 100).unwrap();
        write_pid_file_in(tmp.path(), mp, "vol2", 200).unwrap();

        let (pid, _, vol) = read_pid_file_in(tmp.path(), mp).unwrap();
        assert_eq!(pid, 200);
        assert_eq!(vol, "vol2");
    }

    #[test]
    fn mount_record_lifecycle_fields_are_backward_compatible() {
        let record: MountRecordInfo = serde_json::from_str(
            r#"{
                "record_version": 2,
                "pid": 123,
                "mount_point": "T:",
                "volume": "demo",
                "cache_path": null,
                "instance_id": null
            }"#,
        )
        .expect("legacy mount record should deserialize");

        assert_eq!(record.status, MountRecordStatus::Starting);
        assert_eq!(record.sync_lifecycle, None);
        assert_eq!(record.diagnostics, None);
    }

    #[test]
    fn mount_record_status_update_preserves_diagnostics_discovery() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let path = tmp.path().join("mount.json");
        let endpoint = {
            #[cfg(windows)]
            {
                crate::diagnostics::LocalDiagnosticsEndpoint::WindowsNamedPipe {
                    name: r"\\.\pipe\studiofs-demo-diagnostics".to_string(),
                }
            }
            #[cfg(unix)]
            {
                crate::diagnostics::LocalDiagnosticsEndpoint::UnixSocket {
                    path: "/tmp/studiofs-demo-diagnostics.sock".to_string(),
                }
            }
        };
        let diagnostics = crate::diagnostics::LocalDiagnosticsDiscovery {
            protocol_version: 1,
            session_id: "session-id".to_string(),
            volume: "demo".to_string(),
            volume_uuid: "demo-uuid".to_string(),
            bridge: "test".to_string(),
            mount_point: "T:".to_string(),
            pid: 123,
            cache_path: "cache/demo".to_string(),
            read_only: false,
            started_unix_ms: 456,
            endpoint,
            auth_token: "test-auth-token".to_string(),
        };

        write_json_file_atomically(
            &path,
            &MountRecordInfo {
                record_version: MOUNT_RECORD_VERSION,
                pid: 123,
                mount_point: "T:".to_string(),
                volume: "demo".to_string(),
                cache_path: None,
                instance_id: Some("current-instance".to_string()),
                status: MountRecordStatus::Starting,
                sync_lifecycle: None,
                diagnostics: Some(diagnostics.clone()),
            },
        )
        .expect("write mount record");

        update_mount_record_status_at(
            &path,
            "T:",
            "current-instance",
            MountRecordStatus::Mounted,
            Some("local_ready"),
        )
        .expect("update mount record status");

        let updated: MountRecordInfo =
            serde_json::from_str(&std::fs::read_to_string(&path).expect("read mount record"))
                .expect("parse updated mount record");
        assert_eq!(updated.status, MountRecordStatus::Mounted);
        assert_eq!(updated.sync_lifecycle.as_deref(), Some("local_ready"));
        assert_eq!(updated.diagnostics, Some(diagnostics));
        let debug = format!("{updated:?}");
        assert!(!debug.contains("test-auth-token"));
        assert!(!debug.contains("studiofs-demo-diagnostics"));
    }

    #[test]
    fn write_json_file_atomically_replaces_file_beyond_windows_max_path() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let segment = "d".repeat(120);
        let dir = tmp.path().join(&segment).join(&segment);
        std::fs::create_dir_all(&dir).expect("create long directory");
        let path = dir.join(format!("{segment}.json"));
        assert!(path.as_os_str().len() > 260);

        write_json_file_atomically(&path, &1_u32).expect("write long-path record");
        write_json_file_atomically(&path, &2_u32).expect("replace long-path record");

        let value: u32 = serde_json::from_slice(&std::fs::read(&path).expect("read record"))
            .expect("parse record");
        assert_eq!(value, 2);
        assert_eq!(
            std::fs::read_dir(&dir).expect("list directory").count(),
            1,
            "temporary file must not be left behind"
        );
    }

    #[test]
    fn mount_record_status_update_reports_instance_change_without_rereading() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let path = tmp.path().join("mount.json");
        write_json_file_atomically(
            &path,
            &MountRecordInfo {
                record_version: MOUNT_RECORD_VERSION,
                pid: 123,
                mount_point: "T:".to_string(),
                volume: "demo".to_string(),
                cache_path: None,
                instance_id: Some("current-instance".to_string()),
                status: MountRecordStatus::Starting,
                sync_lifecycle: None,
                diagnostics: None,
            },
        )
        .expect("write mount record");

        let error = update_mount_record_status_at(
            &path,
            "T:",
            "replaced-instance",
            MountRecordStatus::Mounted,
            Some("local_ready"),
        )
        .expect_err("replaced instance should stop publication");

        assert!(matches!(
            error,
            MountRecordUpdateError::InstanceChanged { .. }
        ));
    }

    #[test]
    fn mount_record_status_update_reports_removed_record() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let error = update_mount_record_status_at(
            &tmp.path().join("missing.json"),
            "T:",
            "current-instance",
            MountRecordStatus::Mounted,
            Some("local_ready"),
        )
        .expect_err("removed mount record should stop publication");

        assert!(matches!(error, MountRecordUpdateError::NotFound { .. }));
    }

    #[test]
    fn active_mount_record_candidate_preserves_legacy_records_only() {
        let mut record = MountRecordInfo {
            record_version: MOUNT_RECORD_VERSION,
            pid: 123,
            mount_point: "T:".to_string(),
            volume: "demo".to_string(),
            cache_path: None,
            instance_id: None,
            status: MountRecordStatus::Starting,
            sync_lifecycle: None,
            diagnostics: None,
        };

        assert!(mount_record_is_active_candidate(&record));

        record.instance_id = Some("current-instance".to_string());
        assert!(!mount_record_is_active_candidate(&record));

        record.instance_id = None;
        record.status = MountRecordStatus::Failed;
        assert!(!mount_record_is_active_candidate(&record));
    }

    #[test]
    fn read_missing_pid_file_errors() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let result = read_pid_file_in(tmp.path(), "X:");
        assert!(result.is_err());
        let msg = format!("{}", result.unwrap_err());
        assert!(msg.contains("No mount found"), "unexpected error: {msg}");
    }

    #[test]
    fn remove_nonexistent_pid_file_is_ok() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        // Should not error even though no file exists
        remove_pid_file_in(tmp.path(), "Q:").unwrap();
        remove_pid_file_in(tmp.path(), "Q:").unwrap();
    }

    #[test]
    fn mount_record_file_name_fits_one_path_component() {
        let dir = Path::new("mounts");
        let short = mount_record_path_in_mounts_dir(dir, "/mnt/studio", "json");
        assert_eq!(short, dir.join("mnt_studio.json"));

        let long_a = format!("/{}/a", "deep-directory".repeat(20));
        let long_b = format!("/{}/b", "deep-directory".repeat(20));
        // Same golden name as studiofs-e2e's long_mount_record_path_matches_studiofs_naming.
        assert_eq!(
            mount_record_path_in_mounts_dir(dir, &long_a, "json"),
            dir.join(format!(
                "{}deep-dire-60f3a21b8ec7d1e3.json",
                "deep-directory".repeat(16)
            ))
        );
        for extension in ["json", "lock"] {
            let a = mount_record_path_in_mounts_dir(dir, &long_a, extension);
            let b = mount_record_path_in_mounts_dir(dir, &long_b, extension);
            let name = a.file_name().unwrap().to_str().unwrap();
            assert!(name.len() <= MAX_MOUNT_RECORD_FILE_NAME_BYTES, "{name}");
            assert!(name.ends_with(&format!(".{extension}")), "{name}");
            assert_ne!(a, b, "distinct long mount points must not share a record");
        }
    }

    #[test]
    fn remove_pid_file_propagates_non_not_found_errors() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let path = tmp
            .path()
            .join(format!("{}.json", sanitize_mount_point("Q:")));
        std::fs::create_dir(path).unwrap();

        assert!(remove_pid_file_in(tmp.path(), "Q:").is_err());
    }

    #[test]
    fn inactive_record_cleanup_preserves_a_new_mounts_record() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let path = tmp.path().join("mount.json");
        let lock_path = tmp.path().join("mount.lock");
        let open_lock = || {
            OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&lock_path)
                .unwrap()
        };
        let new_mount = try_acquire_mount_lock_file(open_lock()).unwrap().unwrap();
        std::fs::write(&path, "new mount record").unwrap();
        assert!(remove_pid_file_if_unlocked(&path, open_lock()).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "new mount record");
        drop(new_mount);
        remove_pid_file_if_unlocked(&path, open_lock()).unwrap();
        assert!(!path.exists());
    }

    #[test]
    fn mount_lock_waits_only_for_probes() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let path = tmp.path().join("mount.lock");
        std::fs::write(&path, b"").unwrap();
        let open = || {
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap()
        };
        let reader = open();
        reader.lock_shared().unwrap();
        let mut reader = Some(reader);
        let startup = open();
        assert!(acquire_lock_file_after_probes(&startup, |_| drop(reader.take())).unwrap());
        assert!(reader.is_none(), "the first attempt met the probe");

        assert!(!acquire_lock_file_after_probes(&open(), std::thread::sleep).unwrap());
        drop(startup);
        assert!(
            acquire_lock_file_after_probes(&open(), |_| panic!("uncontended lock waited")).unwrap()
        );
    }

    #[test]
    fn mount_lock_excludes_other_processes_until_close() {
        const PROBE: &str = "STUDIOFS_TEST_MOUNT_LOCK_PROBE";
        if let Some(path) = std::env::var_os(PROBE) {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
                .unwrap();
            let acquired = try_acquire_mount_lock_file(file).unwrap().is_some();
            println!("mount lock acquired = {acquired}");
            return;
        }

        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let path = tmp.path().join("mount.lock");
        std::fs::write(&path, b"existing lock file").unwrap();
        let probe = |expected: bool| {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    std::thread::current().name().unwrap(),
                    "--nocapture",
                ])
                .env(PROBE, &path)
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            assert!(
                String::from_utf8_lossy(&output.stdout)
                    .contains(&format!("mount lock acquired = {expected}")),
                "{output:?}"
            );
        };

        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let owner = try_acquire_mount_lock_file(file).unwrap().unwrap();
        probe(false);
        drop(owner);
        probe(true);
        assert_eq!(std::fs::read(path).unwrap(), b"existing lock file");
    }

    #[test]
    fn try_acquire_mount_lock_file_reports_contention() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let lock_path = tmp.path().join("mount.lock");
        let first = open_private_lock(&lock_path).unwrap();
        let second = open_private_lock(&lock_path).unwrap();

        let guard = try_acquire_mount_lock_file(first)
            .unwrap()
            .expect("first lock acquisition");
        assert!(
            try_acquire_mount_lock_file(second).unwrap().is_none(),
            "second handle should observe the lock as contended"
        );
        drop(guard);

        let third = open_private_lock(&lock_path).unwrap();
        assert!(
            try_acquire_mount_lock_file(third).unwrap().is_some(),
            "lock should be acquirable again after release"
        );
    }

    // ── is_process_running ───────────────────────────────────────────────

    #[cfg(unix)]
    #[test]
    fn unix_process_running_distinguishes_denial_from_exit() {
        for (errno, expected) in [(libc::EPERM, true), (libc::ESRCH, false)] {
            let running = unix_process_running(12345, |pid, signal| {
                assert_eq!((pid, signal), (12345, 0));
                Err(io::Error::from_raw_os_error(errno))
            });
            assert_eq!(running, expected);
        }
    }

    #[cfg(unix)]
    #[test]
    fn unix_signals_reject_group_selectors_before_calling_kill() {
        for pid in [0, i32::MAX as u32 + 1, u32::MAX] {
            for signal in [0, libc::SIGTERM, libc::SIGKILL] {
                let error =
                    checked_unix_signal(pid, signal, |_, _| panic!("unexpected kill")).unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            }
            assert!(!is_process_running(pid));
        }
        for pid in [1, i32::MAX as u32] {
            checked_unix_signal(pid, 0, |target, signal| {
                assert_eq!((target as u32, signal), (pid, 0));
                Ok(())
            })
            .unwrap();
        }
    }

    #[test]
    fn current_process_is_running() {
        assert!(is_process_running(std::process::id()));
    }

    #[test]
    fn bogus_pid_is_not_running() {
        // PID 0xFFFF_FFFE is extremely unlikely to be a real process.
        assert!(!is_process_running(0xFFFF_FFFE));
    }

    #[cfg(windows)]
    #[test]
    fn exited_process_with_retained_child_handle_is_not_running() {
        let mut child = std::process::Command::new("cmd.exe")
            .args(["/C", "exit 0"])
            .spawn()
            .expect("spawn short-lived process");
        let pid = child.id();
        child.wait().expect("wait for child to exit");

        assert!(!is_process_running(pid));
    }
}

/// Detail text of a shared metadata admin failure without the generic
/// `MetaError` category prefix, so CLI messages keep their original
/// wording for failures. The adapter supplies redacted diagnostics.
pub(crate) fn shared_admin_detail(error: &studiofs_meta::MetaError) -> String {
    shared_admin_plain_detail(error).map_or_else(|| error.to_string(), str::to_owned)
}

fn shared_admin_plain_detail(error: &studiofs_meta::MetaError) -> Option<&str> {
    match error {
        studiofs_meta::MetaError::Storage(detail)
        | studiofs_meta::MetaError::RemoteUnavailable(detail)
        | studiofs_meta::MetaError::Timeout(detail) => Some(detail),
        _ => None,
    }
}

/// Converts a shared metadata admin failure into an operator error with
/// [`shared_admin_detail`] wording. Typed errors other than plain storage,
/// availability, and timeout text stay downcastable to `MetaError`.
pub(crate) fn shared_admin_error(error: studiofs_meta::MetaError) -> anyhow::Error {
    if let Some(detail) = shared_admin_plain_detail(&error) {
        anyhow::Error::msg(detail.to_owned())
    } else {
        error.into()
    }
}

#[cfg(test)]
mod shared_admin_error_tests {
    use super::*;

    #[test]
    fn shared_admin_error_keeps_one_operation_label() {
        let error = shared_admin_error(studiofs_meta::MetaError::Storage(
            "postgres health query failed: connection refused".to_owned(),
        ));
        assert_eq!(
            error.to_string(),
            "postgres health query failed: connection refused"
        );
    }

    #[test]
    fn shared_admin_error_keeps_typed_errors_downcastable() {
        let error = shared_admin_error(studiofs_meta::MetaError::RedbDatabaseBusy);
        assert!(matches!(
            error.downcast_ref::<studiofs_meta::MetaError>(),
            Some(studiofs_meta::MetaError::RedbDatabaseBusy)
        ));
    }
}
