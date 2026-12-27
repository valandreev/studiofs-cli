//! Linux local mirror. The state and output directories must be private,
//! pre-existing and disjoint. No path-based fallback on missing kernel support.
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition, WriteTransaction};
use rustix::fs::{self, Mode, OFlags as O, ResolveFlags as R};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    fs::File,
    io::{self, Read, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

const MARK: &[u8] = b".studiofs-backup";
const TMP: &[u8] = b".sfs-tmp-";
const TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("mirror-v1");
fn conflict() -> io::Error {
    io::Error::other("unsafe or conflicting backup identity")
}
fn db_error(_: impl std::fmt::Display) -> io::Error {
    io::Error::other("backup state transaction failed")
}
fn encode<T: Serialize>(v: &T) -> io::Result<Vec<u8>> {
    postcard::to_stdvec(v).map_err(db_error)
}
fn decode<T: DeserializeOwned>(v: &[u8]) -> io::Result<T> {
    postcard::from_bytes(v).map_err(db_error)
}
fn get<T: DeserializeOwned>(tx: &WriteTransaction, key: &[u8]) -> io::Result<Option<T>> {
    let table = tx.open_table(TABLE).map_err(db_error)?;
    table
        .get(key)
        .map_err(db_error)?
        .map(|v| decode(v.value()))
        .transpose()
}
fn put<T: Serialize>(tx: &WriteTransaction, key: &[u8], v: &T) -> io::Result<()> {
    tx.open_table(TABLE)
        .map_err(db_error)?
        .insert(key, encode(v)?.as_slice())
        .map_err(db_error)?;
    Ok(())
}
fn component(name: &[u8]) -> io::Result<()> {
    if matches!(name, b"" | b"." | b"..")
        || name.len() > 255
        || name.contains(&0)
        || name.contains(&b'/')
        || name == MARK
        || name.starts_with(TMP)
    {
        return Err(conflict());
    }
    Ok(())
}
fn root(path: &Path) -> io::Result<File> {
    Ok(fs::openat2(
        fs::CWD,
        path,
        O::RDONLY | O::DIRECTORY | O::CLOEXEC,
        Mode::empty(),
        R::NO_SYMLINKS,
    )?
    .into())
}
fn at(dir: &File, name: &[u8], flags: O) -> io::Result<File> {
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
struct Id(u64, u64, u64);
fn id(f: &File) -> io::Result<Id> {
    let m = f.metadata()?;
    let st = fs::statx(f, "", fs::AtFlags::EMPTY_PATH, fs::StatxFlags::MNT_ID)?;
    if st.stx_mnt_id == 0 {
        return Err(conflict());
    }
    Ok(Id(m.dev(), m.ino(), st.stx_mnt_id))
}
fn capacity(readonly: bool, blocks: u64, block: u64, needed: u64) -> io::Result<()> {
    if readonly {
        return Err(io::ErrorKind::ReadOnlyFilesystem.into());
    }
    if blocks == 0 || blocks.saturating_mul(block) < needed {
        return Err(io::ErrorKind::StorageFull.into());
    }
    Ok(())
}
fn space(dir: &File, needed: u64) -> io::Result<()> {
    let stat = fs::fstatvfs(dir)?;
    capacity(
        stat.f_flag.contains(fs::StatVfsMountFlags::RDONLY)
            || dir.metadata()?.permissions().readonly(),
        stat.f_bavail,
        stat.f_frsize,
        needed,
    )
}
#[derive(Serialize, Deserialize)]
struct Owner {
    volume: String,
    principal: String,
    root: Id,
    marker: Id,
    nonce: [u8; 16],
}
/// Exclusive handle to an already provisioned local filesystem directory.
pub struct Target {
    db: Database,
    path: PathBuf,
    dir: File,
    owner: Owner,
    _marker: File,
}
impl Target {
    /// First use requires an empty target. Subsequent opens require the same
    /// marker, filesystem, directory, volume and effective ACL principal.
    pub fn open(state: &Path, target: &Path, volume: &str, principal: &str) -> io::Result<Self> {
        let path = std::path::absolute(target)?;
        let dir = root(&path)?;
        let local = root(state)?;
        let state_path = state.canonicalize()?;
        let target_path = path.canonicalize()?;
        if state_path.starts_with(&target_path)
            || target_path.starts_with(&state_path)
            || id(&local)? == id(&dir)?
            || volume.is_empty()
            || principal.trim().is_empty()
        {
            return Err(conflict());
        }
        dir.try_lock().map_err(|_| conflict())?;
        space(&dir, 16)?;
        let dbfile = at(&local, b"mirror.redb", O::RDWR | O::CREATE)?;
        if !dbfile.metadata()?.is_file() || dbfile.metadata()?.nlink() != 1 {
            return Err(conflict());
        }
        let db = Database::builder()
            .create_with_backend(redb::backends::FileBackend::new(dbfile))
            .map_err(db_error)?;
        let tx = db.begin_write().map_err(db_error)?;
        let owner = match get::<Owner>(&tx, b"owner")? {
            Some(o) => o,
            None => {
                if fs::Dir::read_from(&dir)?.any(|entry| {
                    entry.map_or(true, |e| !matches!(e.file_name().to_bytes(), b"." | b".."))
                }) {
                    return Err(conflict());
                }
                if id(&root(&path)?)? != id(&dir)? {
                    return Err(conflict());
                }
                let mut mark = at(&dir, MARK, O::WRONLY | O::CREATE | O::EXCL)?;
                let nonce = *uuid::Uuid::new_v4().as_bytes();
                mark.write_all(&nonce)?;
                mark.sync_all()?;
                dir.sync_all()?;
                let owner = Owner {
                    volume: volume.into(),
                    principal: principal.into(),
                    root: id(&dir)?,
                    marker: id(&mark)?,
                    nonce,
                };
                put(&tx, b"owner", &owner)?;
                owner
            }
        };
        if owner.volume != volume || owner.principal != principal || owner.root != id(&dir)? {
            return Err(conflict());
        }
        let marker = at(&dir, MARK, O::RDONLY)?;
        marker.try_lock().map_err(|_| conflict())?;
        tx.commit().map_err(db_error)?;
        local.sync_all()?;
        let this = Self {
            db,
            path,
            dir,
            owner,
            _marker: marker,
        };
        this.check(0)?;
        Ok(this)
    }
    /// Revalidate the configured path and marker, including free space.
    pub fn check(&self, needed: u64) -> io::Result<()> {
        if id(&root(&self.path)?)? != self.owner.root {
            return Err(conflict());
        }
        let mut marker = at(&self.dir, MARK, O::RDONLY)?;
        let meta = marker.metadata()?;
        if id(&marker)? != self.owner.marker
            || !meta.is_file()
            || meta.nlink() != 1
            || meta.len() != 16
        {
            return Err(conflict());
        }
        let mut nonce = [0; 16];
        marker.read_exact(&mut nonce)?;
        if nonce != self.owner.nonce {
            return Err(conflict());
        }
        space(&self.dir, needed)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn backup_target_names() {
        for name in [
            b"".as_slice(),
            b"..",
            b".",
            b"/outside",
            b"a/b",
            b"a\0b",
            b".studiofs-backup",
            b".sfs-tmp-1",
        ] {
            assert!(component(name).is_err())
        }
        assert!(component(b"\xff").is_ok());
    }
    fn fixture() -> (tempfile::TempDir, PathBuf, PathBuf) {
        let d = tempfile::tempdir_in(std::env::current_exe().unwrap().parent().unwrap()).unwrap();
        let s = d.path().join("state");
        let t = d.path().join("output");
        std::fs::create_dir(&s).unwrap();
        std::fs::create_dir(&t).unwrap();
        (d, s, t)
    }
    #[test]
    fn backup_target_binding() {
        let (d, s, t) = fixture();
        let open = || Target::open(&s, &t, "vol", "alice");
        std::fs::write(t.join("other"), b"sentinel").unwrap();
        assert!(open().is_err());
        std::fs::remove_file(t.join("other")).unwrap();
        let a = open().unwrap();
        assert!(open().is_err());
        drop(a);
        assert!(Target::open(&s, &t, "other", "alice").is_err());
        assert!(Target::open(&s, &t, "vol", "bob").is_err());
        let a = open().unwrap();
        let saved = d.path().join("saved");
        std::fs::rename(&t, &saved).unwrap();
        assert!(a.check(0).is_err());
        assert!(!t.exists());
        std::fs::create_dir(&t).unwrap();
        assert!(a.check(0).is_err());
        drop(a);
        assert!(open().is_err());
        assert_eq!(std::fs::read_dir(&t).unwrap().count(), 0);
        std::fs::remove_dir(&t).unwrap();
        std::os::unix::fs::symlink(&saved, &t).unwrap();
        assert!(open().is_err());
    }
    #[test]
    fn backup_target_capacity() {
        assert_eq!(
            capacity(true, 2, 4096, 0).unwrap_err().kind(),
            io::ErrorKind::ReadOnlyFilesystem
        );
        assert_eq!(
            capacity(false, 1, 4096, 4097).unwrap_err().kind(),
            io::ErrorKind::StorageFull
        );
    }
}
