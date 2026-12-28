//! Linux handle-relative operations. Never fall back to path-based mutation.
pub(super) use super::unix::*;
use super::{capacity, conflict};
use rustix::fs::{self, Mode, OFlags as O, ResolveFlags as R};
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};
pub(super) fn root(path: &Path) -> io::Result<File> {
    Ok(fs::openat2(
        fs::CWD,
        path,
        O::RDONLY | O::DIRECTORY | O::CLOEXEC,
        Mode::empty(),
        R::NO_SYMLINKS,
    )?
    .into())
}
pub(super) fn at(dir: &File, name: &[u8], flags: O) -> io::Result<File> {
    let mode = if flags.contains(O::CREATE) {
        Mode::RUSR | Mode::WUSR
    } else {
        Mode::empty()
    };
    Ok(fs::openat2(
        dir,
        name,
        flags | O::CLOEXEC | O::NONBLOCK,
        mode,
        R::BENEATH | R::NO_SYMLINKS | R::NO_XDEV,
    )?
    .into())
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct Id(pub(super) u64, pub(super) u64, pub(super) u64);
// A bind mount can expose the same directory under another mount ID.
// Keep full Id equality for availability checks after binding.
pub(super) fn same_directory(a: Id, b: Id) -> bool {
    a.0 == b.0 && a.1 == b.1
}
// ".." at a bind root leads to its namespace parent, not its backing
// parent. Map the canonical path through the descriptor's mount ID instead.
fn backing_path(path: &Path, mount: u64, mounts: &[u8]) -> io::Result<PathBuf> {
    use std::os::unix::ffi::OsStringExt;
    let decode_path = |field: &[u8]| -> io::Result<PathBuf> {
        let mut bytes = Vec::new();
        let mut parts = field.split(|&b| b == b'\\');
        bytes.extend_from_slice(parts.next().ok_or_else(conflict)?);
        for part in parts {
            let (escape, rest) = part.split_at_checked(3).ok_or_else(conflict)?;
            bytes.push(match escape {
                b"040" => b' ',
                b"011" => b'\t',
                b"012" => b'\n',
                b"134" => b'\\',
                _ => return Err(conflict()),
            });
            bytes.extend_from_slice(rest);
        }
        let path = PathBuf::from(std::ffi::OsString::from_vec(bytes));
        if !path.is_absolute() {
            return Err(conflict());
        }
        Ok(path)
    };
    let wanted = mount.to_string();
    for line in mounts.split(|&b| b == b'\n') {
        let mut fields = line.split(|&b| b == b' ');
        if fields.next() == Some(wanted.as_bytes()) {
            let base = decode_path(fields.nth(2).ok_or_else(conflict)?)?;
            let point = decode_path(fields.next().ok_or_else(conflict)?)?;
            return Ok(base.join(path.strip_prefix(point).map_err(|_| conflict())?));
        }
    }
    Err(conflict())
}
pub(super) fn disjoint(
    (a, left): (&Path, Id),
    (b, right): (&Path, Id),
    mounts: &[u8],
) -> io::Result<()> {
    if a.starts_with(b) || b.starts_with(a) || same_directory(left, right) {
        return Err(conflict());
    }
    if left.0 == right.0 && left.2 != right.2 {
        let a = backing_path(a, left.2, mounts)?;
        let b = backing_path(b, right.2, mounts)?;
        if a.starts_with(&b) || b.starts_with(&a) {
            return Err(conflict());
        }
    }
    Ok(())
}
pub(super) fn id(f: &File) -> io::Result<Id> {
    let m = f.metadata()?;
    let st = fs::statx(f, "", fs::AtFlags::EMPTY_PATH, fs::StatxFlags::MNT_ID)?;
    if st.stx_mnt_id == 0 {
        return Err(conflict());
    }
    Ok(Id(m.dev(), m.ino(), st.stx_mnt_id))
}
pub(super) fn space(dir: &File, needed: u64) -> io::Result<()> {
    let stat = fs::fstatvfs(dir)?;
    capacity(
        stat.f_flag.contains(fs::StatVfsMountFlags::RDONLY)
            || dir.metadata()?.permissions().readonly(),
        stat.f_bavail,
        stat.f_frsize,
        needed,
    )
}

pub(super) fn check_roots(
    client: &Path,
    state: &Path,
    path: &Path,
    dir: &File,
    local: &File,
) -> io::Result<()> {
    let state_path = state.canonicalize()?;
    let target_path = path.canonicalize()?;
    let output = (target_path.as_path(), id(dir)?);
    let mounts = std::fs::read("/proc/self/mountinfo")?;
    disjoint((&state_path, id(local)?), output, &mounts)?;
    disjoint(
        (&client.canonicalize()?, id(&root(client)?)?),
        output,
        &mounts,
    )?;

    Ok(())
}
pub(super) fn sync_dir(file: &File) -> io::Result<()> {
    file.sync_all()
}
pub(super) fn inventory(dir: &File) -> io::Result<File> {
    at(dir, b"mirror.redb", O::RDWR | O::CREATE)
}
pub(super) fn unlink(parent: &File, name: &[u8], directory: bool) -> io::Result<()> {
    let flags = if directory {
        fs::AtFlags::REMOVEDIR
    } else {
        fs::AtFlags::empty()
    };
    Ok(fs::unlinkat(parent, name, flags)?)
}
pub(super) fn rename(
    from: &File,
    src: &[u8],
    dest: &File,
    name: &[u8],
    mode: Publish,
) -> io::Result<()> {
    let flags = match mode {
        Publish::Vacant => fs::RenameFlags::NOREPLACE,
        Publish::ReplaceVerified => fs::RenameFlags::empty(),
    };
    Ok(fs::renameat_with(from, src, dest, name, flags)?)
}
