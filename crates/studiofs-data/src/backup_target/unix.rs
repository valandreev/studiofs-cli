//! Identical Unix operations. Platform-specific opens enforce traversal policy.
use super::{AttrLoss, FileAttrs, conflict, platform::at};
use rustix::fs::{self, Mode, OFlags as O};
use std::{
    fs::{File, Metadata},
    io,
    os::unix::fs::MetadataExt,
};
pub(super) fn sync_file(file: &File) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    {
        fs::fsync(file)?;
        Ok(fs::fcntl_fullfsync(file)?)
    }
    #[cfg(target_os = "linux")]
    file.sync_all()
}

pub(super) fn require_empty(dir: &File) -> io::Result<()> {
    if fs::Dir::read_from(dir)?
        .any(|entry| entry.map_or(true, |e| !matches!(e.file_name().to_bytes(), b"." | b"..")))
    {
        return Err(conflict());
    }

    Ok(())
}
pub(super) fn private(meta: &Metadata) -> bool {
    meta.mode() & 0o7777 == 0o600
}
pub(super) fn single_link(meta: &Metadata) -> bool {
    meta.nlink() == 1
}
pub(super) fn lock(file: &File) -> io::Result<()> {
    file.try_lock().map_err(|_| conflict())
}
pub(super) fn create_marker(dir: &File) -> io::Result<File> {
    at(dir, super::MARK, O::WRONLY | O::CREATE | O::EXCL)
}
pub(super) fn open_marker(root: &File) -> io::Result<File> {
    open(root, super::MARK)
}
pub(super) fn open(dir: &File, name: &[u8]) -> io::Result<File> {
    at(dir, name, O::RDONLY)
}
pub(super) fn directory(dir: &File, name: &[u8]) -> io::Result<File> {
    at(dir, name, O::RDONLY | O::DIRECTORY)
}
pub(super) fn create_stage(parent: &File, name: &[u8], directory: bool) -> io::Result<File> {
    if directory {
        fs::mkdirat(parent, name, Mode::RWXU)?;
        at(parent, name, O::RDONLY | O::DIRECTORY)
    } else {
        at(parent, name, O::RDWR | O::CREATE | O::EXCL)
    }
}
pub(super) enum Publish {
    Vacant,
    ReplaceVerified,
}
impl FileAttrs {
    pub(super) fn actual(file: &File) -> io::Result<Self> {
        let meta = file.metadata()?;
        Ok(Self {
            nanos: i128::from(meta.mtime()) * 1_000_000_000 + i128::from(meta.mtime_nsec()),
            mode: meta.mode() & 0o7777,
        })
    }
    pub(super) fn apply(self, file: &File) -> io::Result<Option<AttrLoss>> {
        let nanos = i64::try_from(self.nanos).map_err(|_| conflict())?;
        let delta = std::time::Duration::from_nanos(nanos.unsigned_abs());
        let epoch = std::time::UNIX_EPOCH;
        let mtime = if nanos < 0 {
            epoch.checked_sub(delta)
        } else {
            epoch.checked_add(delta)
        }
        .ok_or_else(conflict)?;
        if let Err(e) = file.set_modified(mtime)
            && e.kind() != io::ErrorKind::Unsupported
        {
            return Err(e);
        }
        if let Err(e) = fs::fchmod(file, Mode::from_bits_retain(self.mode as _))
            && e != rustix::io::Errno::OPNOTSUPP
        {
            return Err(e.into());
        }
        sync_file(file)?;
        self.observe(file)
    }
}
