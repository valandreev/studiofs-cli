//! Read-only search through the running mount's authenticated diagnostics session.
mod output;
mod target;

use super::{path_sync, utils};
use crate::diagnostics::{
    DiagnosticsClientError, FindQuery, LocalDiagnosticsClient, collector::LocalEvidenceReader,
};
use std::{io, path::PathBuf};
use studiofs_meta::schema::FileType;
use studiofs_vfs::PathSyncState;
use studiofs_vfs::find::{FindFilters, parse_size, resolve_time};

#[derive(Debug, clap::Args)]
#[command(about = "Find files, directories and symlinks in a running StudioFS mount")]
#[command(
    override_usage = "studiofs find <path-in-mount> [OPTIONS]\n       studiofs find <volume> [subpath] [OPTIONS]"
)]
#[command(after_help = "\
A bare name selects a volume. Use ./shots to search from the working directory.
Paths select the deepest containing mount. Parent components (..) and Windows
drive-relative paths are invalid. Links are reported and never followed.
Search visits the selected root (.) first, then children in byte-name order.
This is a live view. Concurrent changes may appear under a new name or be missed.
Filters combine with AND. Patterns are limited to 16 KiB each.
Only --sync-state requests sync_state and optional detail in JSON or JSONL.
Specify all four states to include them on every match. State is sampled live
for each path. A directory reports its own state. Unknown never matches synced.

The default is one absolute native path per line. Unix text and NUL output
preserve original bytes. JSON schema 1 includes path, rel_path, inode, type,
size and mtime. For invalid UTF-8, path_bytes or rel_path_bytes is authoritative.
Only final stats with truncated=false and exit 0 confirm a complete search.

Exit codes: 0 complete (including no matches), 1 invalid arguments or other
error, 2 reserved, 3 mount absent or lost, 5 truncated, 6 mount busy.

Example: studiofs find shots seq01 --iname '*.exr' --type f --newer-than 7d --print0")]
pub(super) struct FindArgs {
    /// Volume name or path inside a mount
    target: PathBuf,
    /// Relative search root within the named volume
    subpath: Option<PathBuf>,
    /// Match the basename
    #[arg(long, value_name = "GLOB")]
    name: Option<String>,
    /// Match the basename using StudioFS case folding
    #[arg(long, value_name = "GLOB")]
    iname: Option<String>,
    /// Match the whole search-relative slash path (* within components, ** across them)
    #[arg(long, value_name = "GLOB")]
    path: Option<String>,
    /// Match a Rust regular expression anywhere in the search-relative slash path
    #[arg(long, value_name = "RE")]
    regex: Option<String>,
    /// File (f), directory (d) or symlink (l). Repeat to accept any listed type
    #[arg(long = "type", value_parser = parse_type, value_name = "f|d|l")]
    types: Vec<FileType>,
    /// Match any listed outbound state. Repeat to select more than one
    #[arg(long = "sync-state", value_parser = parse_sync_state, value_name = "local|synced|error|unknown")]
    sync_states: Vec<PathSyncState>,
    /// Inclusive minimum bytes (also K/M/G or KiB/MiB/GiB)
    #[arg(long, value_parser = parse_size, value_name = "N")]
    min_size: Option<u64>,
    /// Inclusive maximum bytes (also K/M/G or KiB/MiB/GiB)
    #[arg(long, value_parser = parse_size, value_name = "N")]
    max_size: Option<u64>,
    /// Modified strictly after an RFC 3339 time or a duration ago (s, m, h, d, w)
    #[arg(long, value_name = "T")]
    newer_than: Option<String>,
    /// Modified strictly before an RFC 3339 time or a duration ago (s, m, h, d, w)
    #[arg(long, value_name = "T")]
    older_than: Option<String>,
    /// Suppress matches above this depth (root is 0)
    #[arg(long, value_name = "N")]
    mindepth: Option<u32>,
    /// Stop descending at this inclusive depth
    #[arg(long, value_name = "N")]
    maxdepth: Option<u32>,
    /// Maximum visible paths visited including nonmatches (default and cap 1000000, zero truncates)
    #[arg(long, value_name = "N")]
    node_budget: Option<usize>,
    /// Print paths relative to the search root
    #[arg(long)]
    relative: bool,
    /// Terminate each path with NUL instead of a newline
    #[arg(long, group = "format")]
    print0: bool,
    /// Collect entries and stats into one JSON document
    #[arg(long, group = "format")]
    json: bool,
    /// Stream JSON lines with an entry event per match and one final stats event
    #[arg(long, group = "format")]
    jsonl: bool,
}

fn parse_sync_state(value: &str) -> Result<PathSyncState, &'static str> {
    match value {
        "local" => Ok(PathSyncState::Local),
        "synced" => Ok(PathSyncState::Synced),
        "error" => Ok(PathSyncState::Error),
        "unknown" => Ok(PathSyncState::Unknown),
        _ => Err("expected local, synced, error or unknown"),
    }
}

fn parse_type(value: &str) -> Result<FileType, &'static str> {
    match value {
        "f" => Ok(FileType::RegularFile),
        "d" => Ok(FileType::Directory),
        "l" => Ok(FileType::Symlink),
        _ => Err("expected f, d or l"),
    }
}

#[derive(Debug, thiserror::Error)]
enum Failure {
    #[error("invalid find arguments. See studiofs find --help")]
    Invalid,
    #[error("volume is not mounted or the mount went away")]
    Gone,
    #[error("mount is busy with other searches")]
    Busy,
    #[error("find requires a mount with diagnostics protocol v7")]
    Unsupported,
    #[error("encoded find request exceeds 64 KiB")]
    RequestTooLarge,
    #[error("a find entry exceeds the 4 MiB response limit")]
    EntryTooLarge,
    #[error("cannot complete the mounted search")]
    Search,
    #[error("cannot write find output")]
    Output(#[source] io::Error),
}

impl Failure {
    fn from_client(error: anyhow::Error) -> Self {
        // Never echo peer-supplied text, request data or endpoint details.
        if let Some(e) = error.downcast_ref::<DiagnosticsClientError>() {
            return match e.code.as_str() {
                "busy" => Self::Busy,
                "request_too_large" => Self::RequestTooLarge,
                "response_too_large" => Self::EntryTooLarge,
                "unsupported" => Self::Unsupported,
                "mount_gone" => Self::Gone,
                "invalid_path" | "invalid_request" => Self::Invalid,
                _ => Self::Search,
            };
        }
        if let Some(e) = error.downcast_ref::<io::Error>() {
            use io::ErrorKind::*;
            if matches!(
                e.kind(),
                NotFound
                    | ConnectionRefused
                    | ConnectionReset
                    | ConnectionAborted
                    | NotConnected
                    | BrokenPipe
                    | UnexpectedEof
            ) {
                return Self::Gone;
            }
        }
        Self::Search
    }
}

impl FindArgs {
    fn query(&self) -> Result<FindQuery, studiofs_vfs::find::FilterError> {
        let now = jiff::Timestamp::now().as_nanosecond() as i64;
        let bound =
            |time: &Option<String>| time.as_deref().map(|t| resolve_time(t, now)).transpose();
        let filters = FindFilters {
            name: self.name.clone(),
            iname: self.iname.clone(),
            path: self.path.clone(),
            regex: self.regex.clone(),
            types: self.types.clone(),
            sync_states: self.sync_states.clone(),
            min_size: self.min_size,
            max_size: self.max_size,
            newer_than_ns: bound(&self.newer_than)?,
            older_than_ns: bound(&self.older_than)?,
            min_depth: self.mindepth,
            max_depth: self.maxdepth,
            ..Default::default()
        };
        FindQuery::new(filters, self.node_budget)
    }

    pub(super) fn execute(&self) -> anyhow::Result<i32> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        // Retain the native interrupt action. Ctrl+C closes the socket even
        // if a downstream reader has stopped consuming a blocking stdout.
        let result = runtime.block_on(self.run());
        match result {
            Ok(false) => Ok(0),
            Ok(true) => {
                eprintln!("studiofs: warning: find results truncated by node budget");
                Ok(5)
            }
            Err(Failure::Output(error)) if error.kind() == io::ErrorKind::BrokenPipe => Ok(0),
            Err(error) => {
                eprintln!("studiofs: {error}");
                Ok(match error {
                    Failure::Gone => 3,
                    Failure::Busy => 6,
                    _ => 1,
                })
            }
        }
    }

    async fn run(&self) -> Result<bool, Failure> {
        let query = self.query().map_err(|_| Failure::Invalid)?;
        let root = utils::get_client_root().map_err(|_| Failure::Search)?;
        let (discovery, path) =
            target::resolve(&root, &self.target, self.subpath.as_deref()).await?;
        let owner =
            LocalEvidenceReader::new(&root, &discovery.volume, &discovery.volume_uuid, None);
        if owner.select().await.as_ref() != Some(&discovery) {
            return Err(Failure::Gone);
        }
        let client = LocalDiagnosticsClient::new(discovery.clone());
        let mut output = output::Output::new(self, &discovery.mount_point, &path);
        let stats = client
            .find(path, query, async |entries| {
                output.batch(entries)?;
                Ok(())
            })
            .await
            .map_err(|error| match error.downcast::<Failure>() {
                Ok(failure) => failure,
                Err(other) => Failure::from_client(other),
            })?;
        if owner.select().await.as_ref() != Some(&discovery) {
            return Err(Failure::Gone);
        }
        output.finish(&stats)?;
        Ok(stats.truncated)
    }
}

/// Resolve a tier request using the same mount discovery and owner check as find.
pub(super) async fn mounted_target(
    target: &std::path::Path,
    subpath: Option<&std::path::Path>,
) -> anyhow::Result<(LocalDiagnosticsClient, Vec<u8>)> {
    let root = utils::get_client_root()?;
    let (discovery, path) = target::resolve(&root, target, subpath)
        .await
        .map_err(|_| anyhow::anyhow!("tier target unavailable"))?;
    let owner = LocalEvidenceReader::new(&root, &discovery.volume, &discovery.volume_uuid, None);
    if owner.select().await.as_ref() != Some(&discovery) {
        return Err(Failure::Gone.into());
    }
    Ok((LocalDiagnosticsClient::new(discovery), path))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn permissions_timeouts_and_bad_wire_data_are_not_mount_loss() {
        use io::ErrorKind::*;
        for kind in [PermissionDenied, InvalidData, TimedOut, Other] {
            assert!(matches!(
                Failure::from_client(io::Error::from(kind).into()),
                Failure::Search
            ));
        }
        for kind in [NotFound, ConnectionRefused, ConnectionReset, BrokenPipe] {
            assert!(matches!(
                Failure::from_client(io::Error::from(kind).into()),
                Failure::Gone
            ));
        }
    }
}
