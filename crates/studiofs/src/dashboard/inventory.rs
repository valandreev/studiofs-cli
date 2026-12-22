//! Names and mount ownership from the client root. Never opens a volume
//! database: a read lock there could make a concurrent mount fail to start.
use crate::{
    cli::utils,
    diagnostics::collector::{
        ENTRY_LIMIT, is_snapshot,
        records::{lock_held, read_record},
    },
};
use serde_json::Value;
use std::{collections::BTreeMap, fs, io, path::Path};

pub(super) struct Inventory {
    /// False when entries were unreadable, unattributed or over the limit.
    pub complete: bool,
    pub volumes: BTreeMap<String, Presence>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) enum Presence {
    #[default]
    Absent,
    /// Leftover record without an active lock.
    Stale,
    Active(Owner),
    Multiple,
    /// Local files or an active record could not be attributed.
    Uncertain,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Owner {
    pub mount_point: String,
    pub status: Option<utils::MountRecordStatus>,
    /// A hint until the collector verifies the session.
    pub uuid: Option<String>,
}

pub(super) fn scan(root: &Path) -> io::Result<Inventory> {
    let mut inventory = Inventory {
        complete: true,
        volumes: BTreeMap::new(),
    };
    for (index, entry) in entries(&root.join("meta"))?
        .into_iter()
        .flatten()
        .enumerate()
    {
        if index >= ENTRY_LIMIT {
            inventory.complete = false;
            break;
        }
        let Ok(entry) = entry else {
            inventory.complete = false;
            continue;
        };
        let Ok(name) = entry.file_name().into_string() else {
            inventory.complete = false;
            continue;
        };
        if utils::validate_volume_name(&name).is_err() {
            continue;
        }
        match fs::metadata(entry.path().join(format!("{name}.db"))) {
            Ok(meta) if meta.is_file() => {
                inventory.volumes.insert(name, Presence::Absent);
            }
            Ok(_) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) => {}
            Err(_) => {
                inventory.complete = false;
                inventory.volumes.insert(name, Presence::Uncertain);
            }
        }
    }
    if !mounts(&root.join("mounts"), &mut inventory) {
        inventory.complete = false;
        // The unread owner could belong to any volume without a known mount.
        for presence in inventory.volumes.values_mut() {
            if matches!(presence, Presence::Absent | Presence::Stale) {
                *presence = Presence::Uncertain;
            }
        }
    }
    Ok(inventory)
}

fn entries(dir: &Path) -> io::Result<Option<fs::ReadDir>> {
    match fs::read_dir(dir) {
        Ok(entries) => Ok(Some(entries)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Returns false when an active owner might be missing from the result.
fn mounts(dir: &Path, inventory: &mut Inventory) -> bool {
    let volumes = &mut inventory.volumes;
    let Ok(entries) = entries(dir) else {
        return false;
    };
    let mut complete = true;
    for (index, entry) in entries.into_iter().flatten().enumerate() {
        if index >= ENTRY_LIMIT {
            return false;
        }
        let Ok(entry) = entry else {
            complete = false;
            continue;
        };
        let path = entry.path();
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }
        let record = entry
            .file_type()
            .is_ok_and(|kind| kind.is_file())
            .then(|| read_record(&path))
            .flatten();
        if record
            .as_ref()
            .is_some_and(|raw| is_snapshot(raw) || is_snapshot(&raw["diagnostics"]))
        {
            continue;
        }
        let held = lock_held(&path);
        let Some(record) = record
            .and_then(|raw| serde_json::from_value::<utils::MountRecordInfo<Value>>(raw).ok())
            .filter(|record| {
                utils::validate_volume_name(&record.volume).is_ok()
                    && !record.mount_point.is_empty()
                    && path
                        == utils::mount_record_path_in_mounts_dir(dir, &record.mount_point, "json")
            })
        else {
            // Without an owner an unreadable record is only a leftover.
            complete &= held == Some(false);
            continue;
        };
        let name = record.volume;
        match held {
            Some(true) => {
                let presence = volumes.entry(name).or_default();
                *presence = match presence {
                    Presence::Absent | Presence::Stale => Presence::Active(Owner {
                        mount_point: record.mount_point,
                        // Newer clients can add lifecycle states.
                        status: serde_json::from_value(record.status).ok(),
                        uuid: record
                            .diagnostics
                            .map(|d| d.volume_uuid)
                            .filter(|id| !id.is_empty()),
                    }),
                    Presence::Active(_) | Presence::Multiple => Presence::Multiple,
                    Presence::Uncertain => Presence::Uncertain,
                };
            }
            // A record alone does not make a removed volume known again.
            Some(false) => {
                if let Some(presence @ Presence::Absent) = volumes.get_mut(&name) {
                    *presence = Presence::Stale;
                }
            }
            None => {
                inventory.complete = false;
                volumes.insert(name, Presence::Uncertain);
            }
        }
    }
    complete
}
