//! Local APFS only. The mirror has one cooperative writer in private directories.
//! Name checks do not serialize mutations by an unrelated process.
pub(super) use super::unix::*;
use super::{capacity, conflict};
use rustix::fs::{self, Mode, OFlags as O};
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io,
    os::unix::{ffi::OsStrExt, fs::MetadataExt},
    path::{Component, Path, PathBuf},
};

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct Id(u64, u64, u64);

fn mount(file: &File) -> io::Result<fs::StatFs> {
    let s = fs::fstatfs(file)?;
    if !s
        .f_fstypename
        .starts_with(&(*b"apfs\0").map(|b| b as libc::c_char))
        || s.f_flags & (libc::MNT_LOCAL | libc::MNT_IGNORE_OWNERSHIP) as u32
            != libc::MNT_LOCAL as u32
    {
        return Err(io::ErrorKind::Unsupported.into());
    }
    Ok(s)
}
pub(super) fn id(f: &File) -> io::Result<Id> {
    let m = f.metadata()?;
    mount(f)?;
    Ok(Id(m.dev(), m.ino(), fs::fstatvfs(f)?.f_fsid))
}
pub(super) fn space(dir: &File, needed: u64) -> io::Result<()> {
    let s = mount(dir)?;
    capacity(
        s.f_flags & libc::MNT_RDONLY as u32 != 0 || dir.metadata()?.permissions().readonly(),
        s.f_bavail,
        u64::from(s.f_bsize),
        needed,
    )
}
fn owned(file: &File) -> io::Result<()> {
    let m = file.metadata()?;
    if m.uid() != rustix::process::geteuid().as_raw()
        || !matches!(
            (m.is_dir(), m.mode() & 0o7777),
            (true, 0o700) | (false, 0o600 | 0o700)
        )
        || !(m.is_dir() || m.is_file() && single_link(&m))
    {
        return Err(io::ErrorKind::Unsupported.into());
    }
    Ok(())
}
fn walk(path: &Path) -> io::Result<File> {
    let flags = O::RDONLY | O::DIRECTORY | O::NOFOLLOW | O::CLOEXEC;
    let mut dir: File = fs::open("/", flags, Mode::empty())?.into();
    let absolute = std::path::absolute(path)?;
    for part in absolute.components() {
        match part {
            Component::RootDir => continue,
            Component::Normal(name) => dir = fs::openat(&dir, name, flags, Mode::empty())?.into(),
            _ => return Err(conflict()),
        }
    }
    if location(&dir)? != absolute {
        return Err(conflict());
    }
    Ok(dir)
}
pub(super) fn root(path: &Path) -> io::Result<File> {
    let dir = walk(path)?;
    mount(&dir)?;
    owned(&dir)?;
    Ok(dir)
}
fn location(dir: &File) -> io::Result<PathBuf> {
    Ok(PathBuf::from(std::ffi::OsStr::from_bytes(
        fs::getpath(dir)?.as_bytes(),
    )))
}
fn disjoint(a: &File, b: &File) -> io::Result<()> {
    let x = location(a)?;
    let y = location(b)?;
    if x.starts_with(&y) || y.starts_with(&x) || id(a)? == id(b)? {
        return Err(conflict());
    }
    Ok(())
}
/// Reject unsuitable roots before creating role state or contacting a source.
pub fn preflight(client: &Path, target: &Path) -> io::Result<()> {
    disjoint(&root(client)?, &root(target)?)
}
pub(super) struct Roots {
    client: (PathBuf, Id),
    state: (PathBuf, Id),
    inventory: Id,
}
impl Roots {
    pub(super) fn bind(
        client: &Path,
        state: &Path,
        dir: &File,
        local: &File,
    ) -> io::Result<(File, Self)> {
        let c = root(client)?;
        disjoint(&c, dir)?;
        disjoint(local, dir)?;
        let db = inventory(local)?;
        let inventory = id(&db)?;
        Ok((
            db,
            Self {
                inventory,
                client: (std::path::absolute(client)?, id(&c)?),
                state: (std::path::absolute(state)?, id(local)?),
            },
        ))
    }
    pub(super) fn check(&self) -> io::Result<()> {
        let state = root(&self.state.0)?;
        let inventory = open(&state, b"mirror.redb")?;
        if id(&root(&self.client.0)?)? != self.client.1
            || id(&state)? != self.state.1
            || !private(&inventory.metadata()?)
            || id(&inventory)? != self.inventory
        {
            return Err(conflict());
        }
        Ok(())
    }
}

// APFS may resolve a different spelling to this inode. Compare stored bytes,
// not a user-space approximation of APFS normalization or case folding.
fn exact(dir: &File, name: &[u8], file: &File) -> io::Result<()> {
    let m = file.metadata()?;
    if dir.metadata()?.dev() != m.dev() {
        return Err(conflict());
    }
    for entry in fs::Dir::read_from(dir)? {
        let e = entry?;
        if e.file_name().to_bytes() == name && e.ino() == m.ino() {
            return Ok(());
        }
    }
    Err(conflict())
}
pub(super) fn at(dir: &File, name: &[u8], flags: O) -> io::Result<File> {
    if matches!(name, b"" | b"." | b"..") || name.contains(&b'/') {
        return Err(conflict());
    }
    let mode = if flags.contains(O::CREATE) {
        Mode::RUSR | Mode::WUSR
    } else {
        Mode::empty()
    };
    let file: File = fs::openat(
        dir,
        name,
        flags | O::CLOEXEC | O::NOFOLLOW | O::NONBLOCK,
        mode,
    )?
    .into();
    exact(dir, name, &file)?;
    owned(&file)?;
    Ok(file)
}
fn inventory(dir: &File) -> io::Result<File> {
    let f = at(dir, b"mirror.redb", O::RDWR | O::CREATE)?;
    if !private(&f.metadata()?) {
        return Err(conflict());
    }
    Ok(f)
}
pub(super) fn sync_dir(file: &File) -> io::Result<()> {
    sync_file(file)
}
pub(super) fn unlink(parent: &File, name: &[u8], directory: bool) -> io::Result<()> {
    open(parent, name)?;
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
    open(from, src)?;
    match mode {
        Publish::Vacant => fs::renameat_with(from, src, dest, name, fs::RenameFlags::NOREPLACE)?,
        Publish::ReplaceVerified => {
            open(dest, name)?;
            fs::renameat(from, src, dest, name)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::tests::workspace as fixture;
    use super::*;
    use std::{
        fs as disk,
        io::Write,
        os::unix::fs::{PermissionsExt, symlink},
    };
    #[test]
    fn apfs_walk_rejects_alias_and_symlink() {
        let d = fixture();
        let p = d.path();
        disk::create_dir_all(p.join("Child/inner")).unwrap();
        symlink("Child", p.join("link")).unwrap();
        assert!(walk(&p.join("link/inner")).is_err());
        assert!(walk(&p.join("Child/../Child")).is_err());
        assert!(walk(&p.join("Child/inner")).is_ok());
        assert!(walk(&p.join("child/inner")).is_err());
    }
    #[test]
    fn apfs_ownership_precedes_inventory() {
        let d = fixture();
        let s = d.path().join("state");
        let t = d.path().join("target");
        for p in [&s, &t] {
            disk::create_dir(p).unwrap();
            disk::set_permissions(p, disk::Permissions::from_mode(0o700)).unwrap();
        }
        let flags = fs::fstatfs(File::open(&t).unwrap()).unwrap().f_flags;
        if flags & libc::MNT_IGNORE_OWNERSHIP as u32 == 0 {
            disk::set_permissions(&t, disk::Permissions::from_mode(0o755)).unwrap();
        }
        assert_eq!(
            super::super::Target::open(&s, &t, "vol", "a")
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::Unsupported
        );
        assert!(disk::read_dir(s).unwrap().next().is_none());
        assert!(disk::read_dir(t).unwrap().next().is_none());
    }
    #[test]
    fn apfs_alias_mutations_preserve_old() {
        let d = fixture();
        let dir = File::open(d.path()).unwrap();
        for (n, a) in [
            ("Case", "case"),
            ("Café", "Cafe\u{301}"),
            ("Te\u{301}", "Té"),
        ] {
            let old = n.as_bytes();
            let alias = a.as_bytes();
            let mut prior = create_stage(&dir, old, false).unwrap();
            prior.write_all(b"old").unwrap();
            let mut stage = create_stage(&dir, b"stage", false).unwrap();
            stage.write_all(b"new").unwrap();
            assert!(open(&dir, alias).is_err());
            assert!(unlink(&dir, alias, false).is_err());
            assert!(rename(&dir, b"stage", &dir, alias, Publish::ReplaceVerified).is_err());
            if d.path().join(a).exists() {
                assert_eq!(
                    rename(&dir, b"stage", &dir, alias, Publish::Vacant)
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::AlreadyExists
                );
            }
            assert_eq!(disk::read(d.path().join(n)).unwrap(), b"old");
            rename(&dir, b"stage", &dir, old, Publish::ReplaceVerified).unwrap();
            sync_dir(&dir).unwrap();
            assert_eq!(disk::read(d.path().join(n)).unwrap(), b"new");
            unlink(&dir, old, false).unwrap();
            assert!(!d.path().join(n).exists());
        }
    }
    #[test]
    fn apfs_stale_binding_and_vacant_publish() {
        let d = fixture();
        let parent = File::open(d.path()).unwrap();
        let original = create_stage(&parent, b"original", true).unwrap();
        rename(&parent, b"original", &parent, b"moved", Publish::Vacant).unwrap();
        let replacement = create_stage(&parent, b"original", true).unwrap();
        assert!(exact(&parent, b"original", &original).is_err());
        exact(&parent, b"original", &replacement).unwrap();
        exact(&parent, b"moved", &original).unwrap();
        let mut stage = create_stage(&original, b"stage", false).unwrap();
        stage.write_all(b"good").unwrap();
        sync_file(&stage).unwrap();
        rename(&original, b"stage", &original, b"good", Publish::Vacant).unwrap();
        assert!(open(&replacement, b"good").is_err());
        assert_eq!(disk::read(d.path().join("moved/good")).unwrap(), b"good");
    }
    #[test]
    fn backup_target_revalidate_inventory_and_offline_bytes() {
        use super::super::{Target, generation, publication_tests::install};
        use sha2::{Digest, Sha256};
        let d = fixture();
        let client = d.path().join("client");
        let state = client.join("state");
        let output = d.path().join("output");
        for path in [&client, &state, &output] {
            disk::create_dir(path).unwrap();
            disk::set_permissions(path, disk::Permissions::from_mode(0o700)).unwrap();
        }
        let target = Target::open_for_client(&client, &state, &output, "vol", "a").unwrap();
        install(&target, generation(b"f", 1), b"good").unwrap();
        let db = state.join("mirror.redb");
        disk::set_permissions(&db, disk::Permissions::from_mode(0o700)).unwrap();
        assert!(target.check(0).is_err());
        disk::set_permissions(&db, disk::Permissions::from_mode(0o600)).unwrap();
        target.check(0).unwrap();
        let saved = state.join("saved");
        disk::rename(&db, &saved).unwrap();
        let replacement =
            create_stage(&File::open(&state).unwrap(), b"mirror.redb", false).unwrap();
        assert!(target.check(0).is_err());
        assert!(install(&target, generation(b"f", 2), b"nope").is_err());
        drop(replacement);
        disk::rename(&saved, &db).unwrap();
        target.check(0).unwrap();
        let moved = d.path().join("moved");
        disk::rename(&client, &moved).unwrap();
        assert!(target.check(0).is_err());
        drop(target);
        let digest = Sha256::digest(disk::read(output.join("f")).unwrap());
        assert_eq!(digest, Sha256::digest(b"good"));
        eprintln!("offline f sha256={digest:02x?}");
    }
    #[test]
    fn apfs_lock_and_attributes() {
        let d = fixture();
        let dir = File::open(d.path()).unwrap();
        lock(&dir).unwrap();
        assert!(lock(&File::open(d.path()).unwrap()).is_err());
        let f = create_stage(&dir, b"file", false).unwrap();
        let attrs = super::super::FileAttrs {
            nanos: 1700000001123456789,
            mode: 0o700,
        };
        assert!(attrs.apply(&f).unwrap().is_none());
        assert!(super::super::FileAttrs::actual(&f).unwrap() == attrs);
        fs::fchmod(&f, Mode::RWXU | Mode::ROTH).unwrap();
        assert!(open(&dir, b"file").is_err());
    }
}
