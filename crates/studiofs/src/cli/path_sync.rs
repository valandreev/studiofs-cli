//! Read-only CLI for the mounted process's path observations and snapshot waits.
mod status;
mod wait;
use super::mounted_runtime::{
    MountedRuntimeInfo, normalize_path_for_compare, resolve_mounted_runtime_in,
};
use super::utils;
use crate::diagnostics::{
    DiagnosticsClientError, LocalDiagnosticsClient, LocalDiagnosticsDiscovery, PathTarget,
    collector::{ENTRY_LIMIT, LocalEvidenceReader, records},
};
use serde_json::json;
use std::io::{self, Write};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

#[cfg(all(test, unix))]
mod tests;

#[derive(Debug, clap::Args)]
#[command(about = "Wait for a mounted file or subtree snapshot to be published")]
#[command(
    after_help = "Synced does not guarantee peer catch-up or replace an orderly unmount.
Unflushed handle buffers are excluded. This command never flushes them.
Snapshots expire after 300 seconds of inactivity. Each valid wait step renews
the idle timer for the same snapshot without extending --timeout.
Expiry ends the wait with exit 1. The command never captures a replacement.
Exit codes: 0 synced, 1 other error, 2 timeout, 3 mount lost or absent,
4 sticky upload error or BYOS quarantine, 5 node budget exceeded."
)]
pub(super) struct WaitArgs {
    /// Absolute mounted path or path relative to the current directory
    path: PathBuf,
    /// Overall deadline (e.g. 500ms, 30s, 5m, 1h). Default is no client deadline
    #[arg(long, value_parser = duration)]
    timeout: Option<Duration>,
    /// Emit one final JSON object. Progress and warnings go to stderr
    #[arg(long)]
    json: bool,
    /// Maximum visible entries at capture (mount default and limit 1000000)
    #[arg(long)]
    node_budget: Option<usize>,
}

fn duration(raw: &str) -> Result<Duration, &'static str> {
    let error = "expected a duration such as 500ms, 30s, 5m or 1h";
    if let Some(ms) = raw.strip_suffix("ms") {
        return ms.parse().map(Duration::from_millis).map_err(|_| error);
    }
    super::scratch::parse_duration_secs(raw)
        .map(Duration::from_secs)
        .map_err(|_| error)
}

pub(super) enum Query<'a> {
    Status {
        volume: Option<&'a str>,
        path: &'a Path,
        recursive: bool,
        all: bool,
        json: bool,
    },
    Wait(&'a WaitArgs),
}

impl Query<'_> {
    pub(super) fn execute(self) -> anyhow::Result<i32> {
        let root = utils::get_client_root()?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let mut out = io::stdout().lock();
        let code = runtime.block_on(self.run(&root, &mut out, &mut io::stderr().lock()))?;
        out.flush()?;
        Ok(code)
    }

    async fn run(self, root: &Path, out: &mut impl Write, err: &mut impl Write) -> io::Result<i32> {
        match self {
            Self::Status {
                volume,
                path,
                recursive,
                all,
                json,
            } => match status::collect(root, volume, path, recursive, all).await {
                Ok(report) => {
                    if json {
                        write_json(out, &report)?;
                    } else {
                        report.print(out)?;
                    }
                    Ok(0)
                }
                Err(error) => {
                    if json {
                        write_json(
                            out,
                            &json!({
                                "schema_version":1,"error":error.code,"state":"unknown","pending_bytes":null,
                                "logical_bytes":null,"cached_bytes":null,"cached_bytes_granularity":"object",
                                "truncated":null,"skipped":null
                            }),
                        )?;
                    } else {
                        writeln!(err, "studiofs: {}", error.message)?;
                    }
                    Ok(error.exit)
                }
            },
            Self::Wait(args) => wait::run(root, args, out, err).await,
        }
    }
}

fn write_json(out: &mut impl Write, value: &impl serde::Serialize) -> io::Result<()> {
    serde_json::to_writer(&mut *out, value)?;
    writeln!(out)
}

fn count(n: Option<u64>) -> String {
    n.map_or_else(|| "unknown".into(), |n| n.to_string())
}

#[derive(Clone, Copy)]
pub(super) struct Failure {
    code: &'static str,
    message: &'static str,
    pub(super) exit: i32,
}
const GONE: Failure = Failure {
    code: "not_mounted",
    message: "volume is not mounted or the mount went away",
    exit: 3,
};
const INVALID: Failure = Failure::other(
    "invalid_path",
    "expected an absolute mounted path or a volume and relative path without '..'",
);
const UNAVAILABLE: Failure =
    Failure::other("status_unavailable", "cannot observe the requested path");
impl Failure {
    const fn other(code: &'static str, message: &'static str) -> Self {
        Self {
            code,
            message,
            exit: 1,
        }
    }
}

impl From<DiagnosticsClientError> for Failure {
    fn from(error: DiagnosticsClientError) -> Self {
        // Never render arbitrary server messages or continuation data.
        match error.code.as_str() {
            "mount_gone" => GONE,
            "unsupported" => Self::other(
                "unsupported",
                "path diagnostics require a protocol v6 mount",
            ),
            "invalid_path" => INVALID,
            "unknown_or_expired_token" => Self::other(
                "unknown_or_expired_token",
                "mount continuation expired or is unknown",
            ),
            "capacity" => Self::other("capacity", "mount diagnostics limit reached"),
            "step_timeout" => Self {
                code: "step_timeout",
                message: "snapshot capture exceeded the mount step deadline",
                exit: 2,
            },
            _ => UNAVAILABLE,
        }
    }
}

struct Session {
    reader: LocalEvidenceReader,
    discovery: LocalDiagnosticsDiscovery,
    client: LocalDiagnosticsClient,
    path: String,
}

impl Session {
    async fn open(root: &Path, volume: Option<&str>, path: &Path) -> Result<Self, Failure> {
        if path.as_os_str().is_empty() || path.components().any(|c| c == Component::ParentDir) {
            return Err(INVALID);
        }
        let (volume, runtime, relative) = if path.is_absolute() {
            let runtime = absolute_mount(root, path)?;
            if volume.is_some_and(|v| v != runtime.volume) {
                return Err(GONE);
            }
            // Match Windows drive and UNC prefixes case-insensitively but
            // retain the original spelling of every component inside the mount.
            let base = normalize_path_for_compare(&runtime.mount_point).ok_or(INVALID)?;
            let normalized = utils::normalize_mount_point(path.to_str().ok_or(INVALID)?);
            let relative = Path::new(&normalized)
                .components()
                .skip(Path::new(&base).components().count())
                .filter(|c| *c != Component::RootDir)
                .collect::<PathBuf>();
            (runtime.volume.clone(), Some(runtime), relative)
        } else {
            (volume.ok_or(INVALID)?.to_owned(), None, path.to_owned())
        };
        let mut components = Vec::new();
        for part in relative.components() {
            match part {
                Component::Normal(name) => components.push(name.to_str().ok_or(INVALID)?),
                Component::CurDir => {}
                _ => return Err(INVALID),
            }
        }
        let path = if components.is_empty() {
            ".".into()
        } else {
            components.join("/")
        };
        let discovery = LocalEvidenceReader::path_session(root, &volume)
            .await
            .ok_or(GONE)?;
        if runtime.is_some_and(|r| {
            r.pid != discovery.pid || r.mount_point != Path::new(&discovery.mount_point)
        }) {
            return Err(GONE);
        }
        let reader = LocalEvidenceReader::new(root, &volume, &discovery.volume_uuid, None);
        let client = LocalDiagnosticsClient::new(discovery.clone());
        let session = Self {
            reader,
            discovery,
            client,
            path,
        };
        session.confirm().await?;
        Ok(session)
    }

    async fn confirm(&self) -> Result<(), Failure> {
        if self.reader.select().await.as_ref() == Some(&self.discovery) {
            Ok(())
        } else {
            Err(GONE)
        }
    }
}

fn absolute_mount(root: &Path, path: &Path) -> Result<MountedRuntimeInfo, Failure> {
    resolve_mounted_runtime_in(path, locked_mounts(root)?).ok_or(GONE)
}

/// Bounded, read-only enumeration for path queries. Each caller verifies
/// the selected discovery record and session before sending a request.
pub(super) fn locked_mounts(root: &Path) -> Result<Vec<MountedRuntimeInfo>, Failure> {
    let mut mounts = Vec::new();
    for (index, item) in std::fs::read_dir(utils::mounts_dir_in_client_root(root))
        .map_err(|_| GONE)?
        .enumerate()
    {
        if index >= ENTRY_LIMIT {
            return Err(UNAVAILABLE);
        }
        let entry = item.map_err(|_| UNAVAILABLE)?;
        let file = entry.path();
        if file.extension().is_none_or(|ext| ext != "json")
            || records::lock_held(&file) == Some(false)
        {
            continue;
        }
        if !entry.file_type().is_ok_and(|kind| kind.is_file()) {
            return Err(UNAVAILABLE);
        }
        let record: utils::MountRecordInfo =
            serde_json::from_value(records::read_record(&file).ok_or(UNAVAILABLE)?)
                .map_err(|_| UNAVAILABLE)?;
        mounts.push(MountedRuntimeInfo {
            volume: record.volume,
            pid: record.pid,
            mount_point: record.mount_point.into(),
            cache_path: record.cache_path.map(Into::into),
        });
    }
    Ok(mounts)
}

pub(super) fn invalid_wait_arguments(json: bool) -> i32 {
    let error = Failure::other(
        "invalid_arguments",
        "invalid arguments. See studiofs wait-synced --help",
    );
    wait::finish(json, Err(error), None, &mut io::stdout(), &mut io::stderr()).unwrap_or(1)
}
