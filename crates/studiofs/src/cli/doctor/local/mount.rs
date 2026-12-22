//! A mount record is only a hint. The collector independently checks the
//! owner, endpoint, token, volume and session before accepting any Health data.
use crate::{
    cli::utils,
    diagnostics::collector::{
        ENTRY_LIMIT, is_snapshot,
        records::{lock_held, read_record},
    },
};
use std::{
    fs,
    path::{Path, PathBuf},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Mount {
    Absent,
    Stale,
    Failed,
    Active(Option<String>),
    Uncertain,
}

pub(super) fn discover(root: &Path, volume: &str) -> (Mount, Vec<PathBuf>) {
    let mut excluded = Vec::new();
    let owner = inspect(root, volume, &mut excluded).unwrap_or(Mount::Uncertain);
    (owner, excluded)
}

fn inspect(root: &Path, volume: &str, excluded: &mut Vec<PathBuf>) -> Option<Mount> {
    let dir = root.join("mounts");
    let entries = match fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Some(Mount::Absent),
        Err(_) => return None,
    };
    let mut active = None;
    let mut stale = false;
    for (i, entry) in entries.enumerate() {
        if i >= ENTRY_LIMIT {
            return None;
        }
        let entry = entry.ok()?;
        let path = entry.path();
        if path.extension().is_none_or(|ext| ext != "json") {
            continue;
        }
        if !entry.file_type().ok()?.is_file() {
            return None;
        }
        let raw = read_record(&path)?;
        // Names only. Never open paths supplied by a record. Even a different
        // volume or snapshot can be the destination of this report.
        for field in [&raw, &raw["diagnostics"]] {
            for key in ["mount_point", "cache_path"] {
                if let Some(name) = field[key].as_str().filter(|name| !name.is_empty()) {
                    #[cfg(windows)]
                    if key == "mount_point" && name.len() == 2 && utils::is_drive_root(name) {
                        excluded.push(PathBuf::from(format!(r"{name}\")));
                        continue;
                    }
                    excluded.push(PathBuf::from(name));
                }
            }
        }
        if is_snapshot(&raw) || is_snapshot(&raw["diagnostics"]) {
            continue;
        }
        let record: utils::MountRecordInfo = serde_json::from_value(raw).ok()?;
        if record.volume != volume {
            // An uncertain sibling lock affects saving only, never this
            // volume's diagnostic verdict.
            if record.cache_path.as_deref().is_none_or(str::is_empty)
                && lock_held(&path) != Some(false)
            {
                excluded.push(PathBuf::new());
            }
            continue;
        }
        if record.mount_point.is_empty()
            || path != utils::mount_record_path_in_mounts_dir(&dir, &record.mount_point, "json")
        {
            return None;
        }
        if !lock_held(&path)? {
            stale = true;
            continue;
        }
        if active.is_some() {
            return None;
        }
        if record.cache_path.as_deref().is_none_or(str::is_empty) {
            // An unknown protected root blocks saving without changing the
            // owner's diagnostic finding (including startup and failure).
            excluded.push(PathBuf::new());
        }
        active = Some(if record.status == utils::MountRecordStatus::Failed {
            Mount::Failed
        } else {
            Mount::Active(record.diagnostics.map(|d| d.volume_uuid))
        });
    }
    Some(active.unwrap_or(if stale { Mount::Stale } else { Mount::Absent }))
}
