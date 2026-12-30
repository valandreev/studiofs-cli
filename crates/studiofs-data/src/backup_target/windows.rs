//! Private local NTFS only. Marker sharing coordinates participating writers.
//! Class 10 rename has no conditional target-ID compare against another writer.
use super::{AttrLoss, FileAttrs, MARK, TMP, capacity, conflict};
use serde::{Deserialize, Serialize};
use std::{
    fs::{File, OpenOptions},
    io,
    os::windows::fs::{FileExt, MetadataExt, OpenOptionsExt},
    path::{Component, Path, PathBuf, Prefix},
};
use studiofs_backup_ntfs::{self as nt, Access};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Id(u64, [u8; 16]);
pub(super) fn id(f: &File) -> io::Result<Id> {
    let (volume, file) = nt::identity(f)?;
    Ok(Id(volume, file))
}
fn text(name: &[u8]) -> io::Result<&str> {
    std::str::from_utf8(name).map_err(|_| conflict())
}
pub(super) fn component(depth: usize, name: &[u8]) -> io::Result<()> {
    let s = text(name)?;
    nt::validate(s)?;
    let lower = s.to_ascii_lowercase();
    if (depth == 0 && lower.as_bytes() == MARK) || lower.as_bytes().starts_with(TMP) {
        return Err(conflict());
    }
    Ok(())
}

// GetFullPathNameW can silently strip a trailing dot or space. Validate
// caller spelling before resolving a relative path.
pub(super) fn absolute(path: &Path) -> io::Result<PathBuf> {
    for part in path.components() {
        match part {
            Component::Normal(n) => nt::validate(n.to_str().ok_or_else(conflict)?)?,
            Component::ParentDir => return Err(conflict()),
            Component::Prefix(p)
                if !matches!(p.kind(), Prefix::Disk(_) | Prefix::VerbatimDisk(_)) =>
            {
                return Err(conflict());
            }
            _ => {}
        }
    }
    std::path::absolute(path)
}
pub(super) fn validate_drive(volume: &File) -> io::Result<()> {
    if volume.metadata()?.file_attributes() & 1024 != 0 {
        return Err(conflict());
    }
    nt::require_volume_root(volume)?;
    Ok(())
}
fn walk(path: &Path, private: bool) -> io::Result<Vec<File>> {
    let absolute = absolute(path)?;
    let mut parts = absolute.components();
    let Some(Component::Prefix(prefix)) = parts.next() else {
        return Err(conflict());
    };
    let (Prefix::Disk(d) | Prefix::VerbatimDisk(d)) = prefix.kind() else {
        return Err(conflict());
    };
    if parts.next() != Some(Component::RootDir) {
        return Err(conflict());
    }
    nt::require_local_drive(d)?;
    let volume = OpenOptions::new()
        .read(true)
        .custom_flags(0x02200000)
        .share_mode(7)
        .open(format!("{}:\\", char::from(d)))?;
    validate_drive(&volume)?;
    let mut stack = vec![volume];
    let mut parts = parts.peekable();
    while let Some(part) = parts.next() {
        let Component::Normal(n) = part else {
            return Err(conflict());
        };
        let access = if private && parts.peek().is_none() {
            Access::Directory
        } else {
            Access::Ancestor
        };
        stack.push(nt::open(
            stack.last().ok_or_else(conflict)?,
            n.to_str().ok_or_else(conflict)?,
            access,
        )?);
    }
    if stack.len() == 1 {
        return Err(conflict());
    }
    Ok(stack)
}
pub(super) fn root(path: &Path) -> io::Result<File> {
    walk(path, true)?.pop().ok_or_else(conflict)
}
fn separate(a: &[File], b: &[File]) -> io::Result<()> {
    for (left, right) in [(a, b), (b, a)] {
        let last = id(left.last().ok_or_else(conflict)?)?;
        for item in right {
            if id(item)? == last {
                return Err(conflict());
            }
        }
    }
    Ok(())
}
pub(super) fn pins(path: &Path, state: &Path, dir: &File, local: &File) -> io::Result<Vec<File>> {
    let mut stack = walk(path, true)?;
    if id(stack.last().ok_or_else(conflict)?)? != id(dir)? {
        return Err(conflict());
    }
    stack.extend(walk(state, true)?);
    if id(stack.last().ok_or_else(conflict)?)? != id(local)? {
        return Err(conflict());
    }
    Ok(stack)
}
pub(super) fn check_roots(
    client: &Path,
    state: &Path,
    path: &Path,
    _: &File,
    _: &File,
) -> io::Result<()> {
    let output = walk(path, true)?;
    separate(&walk(client, false)?, &output)?;
    separate(&walk(state, true)?, &output)
}
/// Hold the validated source, inventory and ancestors until shutdown.
pub struct Prepared {
    pub source: PathBuf,
    pub inventory: PathBuf,
    _pins: Vec<File>,
}
/// Check the target before creating any state. A trusted client root is
/// provisioned by discover. Each backup-specific child must be private.
pub fn prepare(client: &Path, target: &Path, volume: &str) -> io::Result<Prepared> {
    nt::validate(volume)?;
    let mut client_stack = walk(client, false)?;
    let output = walk(target, true)?;
    separate(&client_stack, &output)?;
    let backups = nt::open(
        client_stack.last().ok_or_else(conflict)?,
        "backup",
        Access::PrivateDirectory,
    )?;
    let session = nt::open(&backups, volume, Access::PrivateDirectory)?;
    for child in ["source", "inventory"] {
        client_stack.push(nt::open(&session, child, Access::PrivateDirectory)?);
    }
    let base = client.join("backup").join(volume);
    client_stack.extend([session, backups]);
    client_stack.extend(output);
    Ok(Prepared {
        source: base.join("source"),
        inventory: base.join("inventory"),
        _pins: client_stack,
    })
}
/// Provision a test mirror with the same owner-only DACL as backup state.
#[cfg(any(test, feature = "test-utils"))]
pub fn private_child(parent: &Path, name: &str) -> io::Result<()> {
    let stack = walk(parent, false)?;
    nt::open(
        stack.last().ok_or_else(conflict)?,
        name,
        Access::PrivateDirectory,
    )?;
    Ok(())
}
pub(super) fn space(dir: &File, needed: u64) -> io::Result<()> {
    capacity(false, nt::available(dir)?, 1, needed)
}
pub(super) fn require_empty(dir: &File) -> io::Result<()> {
    if nt::empty(dir)? {
        Ok(())
    } else {
        Err(conflict())
    }
}
pub(super) fn sync_file(file: &File) -> io::Result<()> {
    file.sync_all()
}
pub(super) fn sync_dir(dir: &File) -> io::Result<()> {
    dir.sync_all()
}
pub(super) fn inventory(dir: &File) -> io::Result<File> {
    nt::open(dir, "mirror.redb", Access::Inventory)
}
pub(super) fn create_marker(dir: &File) -> io::Result<File> {
    nt::open(dir, text(MARK)?, Access::NewMarker)
}
pub(super) fn open_marker(root: &File) -> io::Result<File> {
    nt::open(root, text(MARK)?, Access::Marker)
}
pub(super) fn open(dir: &File, name: &[u8]) -> io::Result<File> {
    nt::open(dir, text(name)?, Access::Read)
}
pub(super) fn nonce(f: &File, out: &mut [u8; 16]) -> io::Result<()> {
    if f.seek_read(out, 0)? != 16 || nt::permissions(f)? != nt::PRIVATE {
        return Err(conflict());
    }
    Ok(())
}
pub(super) fn directory(dir: &File, name: &[u8]) -> io::Result<File> {
    nt::open(dir, text(name)?, Access::Directory)
}
pub(super) fn create_stage(dir: &File, name: &[u8], directory: bool) -> io::Result<File> {
    nt::open(
        dir,
        text(name)?,
        if directory {
            Access::CreateDirectory
        } else {
            Access::CreateFile
        },
    )
}
// A reader sharing DELETE can keep the name visible after disposition.
// Keep the inventory and defer until the name is actually absent.
pub(super) fn retire(file: File, parent: &File, name: &[u8]) -> io::Result<()> {
    unlink(&file)?;
    drop(file);
    if super::existing(parent, name)?.is_some() {
        return Err(conflict());
    }
    Ok(())
}
pub(super) fn unlink(file: &File) -> io::Result<()> {
    nt::dispose(file)
}
pub(super) enum Publish {
    Vacant,
    ReplaceVerified,
}
pub(super) fn rename(file: &File, parent: &File, name: &[u8], mode: Publish) -> io::Result<()> {
    nt::rename(
        file,
        parent,
        text(name)?,
        matches!(mode, Publish::ReplaceVerified),
    )
}
impl FileAttrs {
    pub(super) fn actual(file: &File) -> io::Result<Self> {
        let mode = match nt::permissions(file)? {
            nt::PRIVATE => 0o600,
            nt::EXECUTABLE => 0o700,
            _ => return Err(conflict()),
        };
        Ok(Self {
            nanos: (i128::from(file.metadata()?.last_write_time()) - 116444736000000000) * 100,
            mode,
        })
    }
    pub(super) fn apply(self, file: &File) -> io::Result<Option<AttrLoss>> {
        let ns = i64::try_from(self.nanos).map_err(|_| conflict())?;
        let delta = std::time::Duration::from_nanos(ns.unsigned_abs());
        let epoch = std::time::UNIX_EPOCH;
        let stamp = if ns < 0 {
            epoch.checked_sub(delta)
        } else {
            epoch.checked_add(delta)
        }
        .ok_or_else(conflict)?;
        if self.mode == 0o700 {
            nt::set_executable(file)?;
        }
        file.set_modified(stamp)?;
        file.sync_all()?;
        self.observe(file)
    }
}
