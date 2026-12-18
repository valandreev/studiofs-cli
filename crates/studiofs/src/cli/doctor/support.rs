//! Separate projection for sharing. Never forward the full stdout document:
//! scan samples and sync generations identify local state.
use super::{Report, Row, Status, local::Checks};
use crate::cli::mounted_runtime::normalize_path_for_compare;
use serde_json::{Value, json};
use std::{
    io::{self, Write},
    path::{Path, PathBuf},
};

const POLICY: &str = "Excluded credentials, tokens, connection strings, URLs, private paths, filenames, identifiers, raw errors, events, logs, configuration, cache data and file contents.";

fn check(row: &Row) -> Value {
    // These strings are static Doctor vocabulary, never probe messages.
    let f = &row.finding;
    let mut value = json!({
        "id": row.id, "elapsed_ms": row.elapsed_ms, "status": f.status,
        "severity": f.severity, "reason": f.reason, "evidence": f.evidence,
        "action": f.action,
    });
    if let Some(sample) = &f.sync_health {
        value["sync_health"] = json!({
            "age_ms": sample.age_ms, "validity": sample.validity,
            "verdict": sample.verdict, "outbound": sample.outbound,
            "reasons": sample.reasons, "actions": sample.actions,
        });
    }
    if let Some(scan) = &f.scan {
        let findings: Vec<_> = scan
            .findings
            .iter()
            .map(|finding| json!({"kind": finding.kind, "count": finding.count}))
            .collect();
        value["scan"] = json!({
            "reason": scan.reason, "outcome": scan.outcome,
            "coverage": {
                "metadata": scan.coverage.metadata, "scratch": scan.coverage.scratch,
                "payload": scan.coverage.payload,
            },
            "findings": findings,
        });
    }
    value
}

impl Report {
    fn coverage(&self) -> &'static str {
        if self.result == Status::Unknown
            || self.checks.iter().any(|row| {
                row.finding.status == Status::Unknown || row.finding.reason == "service_timeout"
            })
        {
            "incomplete"
        } else {
            "complete"
        }
    }

    pub(super) fn support_json(&self) -> Value {
        json!({
            "schema_version": 1, "local_only": self.local_only,
            "observed_at_unix_ms": self.observed_at_unix_ms, "elapsed_ms": self.elapsed_ms,
            "result": self.result, "coverage": self.coverage(), "sanitization": POLICY,
            "checks": self.checks.iter().map(check).collect::<Vec<_>>(),
        })
    }

    pub(super) fn notice(&self, out: &mut impl Write) -> io::Result<()> {
        writeln!(
            out,
            "Support report saved locally. Coverage: {}. {POLICY} Nothing was sent to support. Review before sharing.",
            self.coverage()
        )
    }

    pub(super) fn save(&self, destination: &Destination) -> io::Result<()> {
        self.save_with(destination, || {}, || {})
    }

    pub(super) fn save_with(
        &self,
        destination: &Destination,
        before_stage: impl FnOnce(),
        before_publish: impl FnOnce(),
    ) -> io::Result<()> {
        destination.verify()?;
        before_stage();
        #[cfg(unix)]
        let (mut staged, stage) = pinned::create(&destination.directory)?;
        #[cfg(windows)]
        let stage = windows_stage::create(&destination.directory)?;
        #[cfg(windows)]
        let mut staged = &stage.file;
        #[cfg(not(any(unix, windows)))]
        let mut staged = tempfile::NamedTempFile::new_in(&destination.parent)?;
        serde_json::to_writer_pretty(&mut staged, &self.support_json())?;
        writeln!(staged)?;
        #[cfg(any(unix, windows))]
        staged.sync_all()?;
        #[cfg(not(any(unix, windows)))]
        staged.as_file().sync_all()?;
        before_publish();
        destination.verify()?;
        #[cfg(any(unix, windows))]
        stage.publish(&destination.name)?;
        #[cfg(not(any(unix, windows)))]
        #[expect(
            clippy::disallowed_methods,
            reason = "std rename can replace files. Both names use a canonical directory and Windows path failures are reported"
        )]
        staged.persist_noclobber(destination.parent.join(&destination.name))?;
        destination.verify()
    }
}

pub(super) struct Destination {
    parent: PathBuf,
    requested: PathBuf,
    name: std::ffi::OsString,
    #[cfg(unix)]
    directory: std::fs::File,
    #[cfg(not(unix))]
    directory: same_file::Handle,
}

impl Destination {
    fn verify(&self) -> io::Result<()> {
        #[cfg(unix)]
        let expected = {
            use std::os::unix::fs::MetadataExt;
            let metadata = self.directory.metadata()?;
            (metadata.dev(), metadata.ino())
        };
        #[cfg(not(unix))]
        let expected = &self.directory;
        for path in [&self.requested, &self.parent] {
            if !path.symlink_metadata()?.is_dir() || !expected.eq(&identity(path)?) {
                return Err(io::ErrorKind::InvalidInput.into());
            }
        }
        Ok(())
    }
}

#[cfg(unix)]
mod pinned;
#[cfg(windows)]
mod windows_stage;

pub(super) fn destination(
    path: &Path,
    local: &Checks,
    cache: Option<&Path>,
) -> io::Result<Destination> {
    let invalid = || io::Error::from(io::ErrorKind::InvalidInput);
    let name = path.file_name().ok_or_else(invalid)?;
    // Do not silently turn a trailing separator or "." into a file name.
    if !path
        .as_os_str()
        .as_encoded_bytes()
        .ends_with(name.as_encoded_bytes())
        || (cfg!(windows) && invalid_windows_name(&name.to_string_lossy()))
    {
        return Err(invalid());
    }
    let absolute = std::path::absolute(path)?;
    let directory = absolute.parent().ok_or_else(invalid)?;
    if !directory.symlink_metadata()?.is_dir() {
        return Err(invalid());
    }
    #[cfg(unix)]
    let pinned = pinned::open(directory)?;
    #[cfg(not(unix))]
    let pinned = identity(directory)?;
    let parent = directory.canonicalize()?;
    let destination = parent.join(name);
    let output = Destination {
        requested: directory.to_owned(),
        name: name.to_owned(),
        parent: parent.clone(),
        directory: pinned,
    };
    output.verify()?;

    // Compare whole ancestors, including Windows drive roots, without
    // resolving or probing any path supplied by a mount or cache record.
    for recorded in local.recorded_paths().ok_or_else(invalid)? {
        // Mount appends the volume UUID after choosing the cache base.
        // A base alias can hide every component except that final UUID.
        if let Some(id) = recorded.file_name().and_then(|n| n.to_str())
            && uuid::Uuid::parse_str(id).is_ok()
            && parent.ancestors().any(|dir| {
                dir.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.eq_ignore_ascii_case(id))
            })
        {
            return Err(invalid());
        }
        let recorded = normalize_path_for_compare(&recorded.components().collect::<PathBuf>())
            .ok_or_else(invalid)?;
        if absolute
            .ancestors()
            .chain(destination.ancestors())
            .any(|p| normalize_path_for_compare(p).as_ref() == Some(&recorded))
        {
            return Err(invalid());
        }
    }
    // A symlink at the UUID itself can hide the entire recorded path.
    // Probe only the chosen destination's ancestors, without following index links.
    for ancestor in parent.ancestors() {
        let layout = studiofs_cache::runtime::LocalPayloadLayout::from_cache_root(ancestor);
        let Ok(index) = layout.index_dir.symlink_metadata() else {
            continue;
        };
        // A provisioned cache has payload and upload siblings. Inspect their
        // entries when the index is linked, without resolving any of the links.
        let cache_found = if index.is_symlink() {
            layout.payload_root.symlink_metadata().is_ok()
                || layout.upload_stage_root.symlink_metadata().is_ok()
        } else {
            index.is_dir() && layout.redb_index_path.symlink_metadata().is_ok()
        };
        if cache_found {
            return Err(invalid());
        }
    }
    let root = local.client_root().ok_or_else(invalid)?;
    for protected in std::iter::once(root).chain(cache) {
        if protected.try_exists()? {
            let protected_id = identity(protected)?;
            for ancestor in parent.ancestors() {
                if identity(ancestor)? == protected_id {
                    return Err(invalid());
                }
            }
        } else if let Some(dir) = std::path::absolute(protected)?.parent()
            && dir.try_exists()?
            && dir.canonicalize()? == parent
            && protected.file_name() == Some(name)
        {
            return Err(invalid());
        }
    }
    local.inventory_unchanged().ok_or_else(invalid)?;
    output.verify()?;
    Ok(output)
}

#[cfg(unix)]
fn identity(path: &Path) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    // Searching an ancestor does not require permission to read its contents.
    let metadata = std::fs::metadata(path)?;
    Ok((metadata.dev(), metadata.ino()))
}

#[cfg(not(unix))]
fn identity(path: &Path) -> io::Result<same_file::Handle> {
    same_file::Handle::from_path(path)
}

fn invalid_windows_name(name: &str) -> bool {
    let stem = name
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end_matches(' ')
        .to_ascii_uppercase();
    name.contains(':')
        || name.ends_with([' ', '.'])
        || matches!(
            stem.as_str(),
            "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
        )
        || stem
            .strip_prefix("COM")
            .or_else(|| stem.strip_prefix("LPT"))
            .is_some_and(|suffix| {
                matches!(
                    suffix,
                    "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
                )
            })
}

#[test]
fn support_report_windows_names() {
    for name in [
        "CON",
        "prn.txt",
        "AuX .json",
        "nul.foo.bar",
        "COM1",
        "LPT9.json",
        "com¹",
        "CONIN$",
        "CONOUT$",
        "a:b",
        "a ",
        "a.",
    ] {
        assert!(invalid_windows_name(name), "{name}");
    }
    for name in ["console", "com10.json", "lpt0", "a.b", ".hidden"] {
        assert!(!invalid_windows_name(name), "{name}");
    }
}
