//! Dedicated local mirror. The state and output directories must be private,
//! pre-existing and disjoint. No path-based fallback on missing kernel support.
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition, WriteTransaction};
#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
use linux as platform;
#[cfg(target_os = "macos")]
mod macos;
#[cfg(target_os = "macos")]
use macos as platform;
#[cfg(target_os = "macos")]
pub use macos::preflight;
#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;
#[cfg(windows)]
use windows as platform;
#[cfg(all(windows, feature = "test-utils"))]
pub use windows::private_child;
#[cfg(windows)]
pub use windows::{Prepared, prepare};
#[cfg(all(test, windows))]
mod ntfs_tests;
#[cfg(all(test, target_os = "linux"))]
use linux::{disjoint, same_directory};
use platform::{Id, id, root, space};
#[cfg(all(test, unix))]
use rustix::fs::{self, Mode};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    fs::File,
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

const MARK: &[u8] = b".studiofs-backup";
const TMP: &[u8] = b".sfs-tmp-";
const TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("mirror-v1");
fn single_link(file: &File) -> io::Result<bool> {
    #[cfg(unix)]
    {
        Ok(platform::single_link(&file.metadata()?))
    }
    #[cfg(windows)]
    {
        studiofs_backup_ntfs::single_link(file)
    }
}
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
fn component(depth: usize, name: &[u8]) -> io::Result<()> {
    #[cfg(windows)]
    platform::component(depth, name)?;
    if matches!(name, b"" | b"." | b"..")
        || name.len() > 255
        || name.contains(&0)
        || name.contains(&b'/')
        || (depth == 0 && name == MARK)
        || name.starts_with(TMP)
    {
        return Err(conflict());
    }
    Ok(())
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
    #[cfg(test)]
    fault: Option<Fault>,
    db: Database,
    path: PathBuf,
    dir: File,
    owner: Owner,
    _marker: File,
    #[cfg(target_os = "macos")]
    roots: macos::Roots,
    #[cfg(windows)]
    _pins: Vec<File>,
    metrics: tokio::sync::watch::Sender<Metrics>,
    coverage: Option<(i64, std::time::Instant)>,
    throttle: std::sync::Arc<crate::payload_throttle::PayloadThrottle>,
}
impl Target {
    /// First use requires an empty target. Subsequent opens require the same
    /// marker, filesystem, directory, volume and effective ACL principal.
    pub fn open(state: &Path, target: &Path, volume: &str, principal: &str) -> io::Result<Self> {
        Self::open_for_client(state, state, target, volume, principal)
    }
    /// Also exclude the entire persistent client root, including bind aliases.
    pub fn open_for_client(
        client: &Path,
        state: &Path,
        target: &Path,
        volume: &str,
        principal: &str,
    ) -> io::Result<Self> {
        #[cfg(unix)]
        let path = std::path::absolute(target)?;
        #[cfg(windows)]
        let path = platform::absolute(target)?;
        let dir = root(&path)?;
        let local = root(state)?;
        #[cfg(any(windows, target_os = "linux"))]
        platform::check_roots(client, state, &path, &dir, &local)?;
        if volume.is_empty() || principal.trim().is_empty() {
            return Err(conflict());
        }
        #[cfg(windows)]
        let pins = platform::pins(&path, state, &dir, &local)?;
        #[cfg(unix)]
        platform::lock(&dir)?;
        space(&dir, 16)?;
        #[cfg(target_os = "macos")]
        let (dbfile, roots) = macos::Roots::bind(client, state, &dir, &local)?;
        #[cfg(any(windows, target_os = "linux"))]
        let dbfile = platform::inventory(&local)?;
        if !dbfile.metadata()?.is_file() || !single_link(&dbfile)? {
            return Err(conflict());
        }
        let db = Database::builder()
            .create_with_backend(redb::backends::FileBackend::new(dbfile))
            .map_err(db_error)?;
        let tx = db.begin_write().map_err(db_error)?;
        let owner = match get::<Owner>(&tx, b"owner")? {
            Some(o) => o,
            None => {
                platform::require_empty(&dir)?;
                if id(&root(&path)?)? != id(&dir)? {
                    return Err(conflict());
                }
                let mut mark = platform::create_marker(&dir)?;
                let nonce = *uuid::Uuid::new_v4().as_bytes();
                mark.write_all(&nonce)?;
                platform::sync_file(&mark)?;
                platform::sync_dir(&dir)?;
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
        let marker = platform::open_marker(&dir)?;
        #[cfg(unix)]
        platform::lock(&marker)?;
        queue::initialize(&tx)?;
        tx.commit().map_err(db_error)?;
        platform::sync_dir(&local)?;
        #[cfg(unix)]
        if !platform::private(&marker.metadata()?) {
            return Err(io::ErrorKind::Unsupported.into());
        }

        let this = Self {
            #[cfg(test)]
            fault: None,
            db,
            path,
            dir,
            owner,
            _marker: marker,
            #[cfg(target_os = "macos")]
            roots,
            #[cfg(windows)]
            _pins: pins,
            metrics: tokio::sync::watch::Sender::new(Metrics::default()),
            coverage: None,
            throttle: std::sync::Arc::new(crate::payload_throttle::PayloadThrottle::new(0, 100)),
        };
        this.check(0)?;
        this.recover()?;
        this.refresh_counts()?;
        Ok(this)
    }
    /// Revalidate the configured path and marker, including free space.
    pub fn check(&self, needed: u64) -> io::Result<()> {
        #[cfg(target_os = "macos")]
        self.roots.check()?;
        if id(&root(&self.path)?)? != self.owner.root {
            return Err(conflict());
        }
        #[cfg(unix)]
        let mut marker = platform::open_marker(&self.dir)?;
        #[cfg(windows)]
        let marker = self._marker.try_clone()?;
        let meta = marker.metadata()?;
        #[cfg(target_os = "macos")]
        if !platform::private(&meta) || id(&self._marker)? != self.owner.marker {
            return Err(conflict());
        }
        if id(&marker)? != self.owner.marker
            || !meta.is_file()
            || !single_link(&marker)?
            || meta.len() != 16
        {
            return Err(conflict());
        }
        let mut nonce = [0; 16];
        #[cfg(unix)]
        marker.read_exact(&mut nonce)?;
        #[cfg(windows)]
        platform::nonce(&marker, &mut nonce)?;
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
    #[cfg(target_os = "linux")]
    fn backup_target_bind_subdirectory_alias() {
        let mounts = br"1 0 7:0 / / rw - ext4 dev rw
2 1 7:0 /private\040state/empty /mirror rw - ext4 dev rw
3 1 7:0 /other /safe rw - ext4 dev rw
";
        let client = (Path::new("/private state"), Id(7, 1, 1));
        let alias = (Path::new("/mirror"), Id(7, 2, 2));
        assert!(disjoint(client, alias, mounts).is_err());
        assert!(disjoint(alias, client, mounts).is_err());
        assert!(disjoint(client, (Path::new("/safe"), Id(7, 3, 3)), mounts).is_ok());
        assert!(disjoint(client, alias, b"").is_err());
    }
    #[test]
    #[cfg(target_os = "linux")]
    fn backup_target_bind_alias() {
        let target = Id(7, 42, 1);
        let alias = Id(7, 42, 2);
        assert!(same_directory(target, alias));
        assert_ne!(
            target, alias,
            "a remount must still invalidate an active binding"
        );
        assert!(!same_directory(target, Id(8, 42, 1)));
        assert!(!same_directory(target, Id(7, 43, 1)));
        let (_d, _, t) = fixture();
        assert!(Target::open(&t, &t, "vol", "alice").is_err());
        assert_eq!(std::fs::read_dir(t).unwrap().count(), 0);
    }
    #[test]
    fn backup_target_marker_only_at_root() {
        let parent = b"parent".to_vec();
        assert!(key(b'f', &[MARK.to_vec()]).is_err());
        assert!(key(b'q', &[MARK.to_vec(), parent.clone()]).is_err());
        assert!(key(b'f', &[parent.clone(), b".sfs-tmp-stage".to_vec()]).is_err());
        assert!(key(b'f', &[parent.clone(), MARK.to_vec()]).is_ok());
        assert!(key(b'q', &[parent.clone(), MARK.to_vec(), parent]).is_ok());
    }
    #[test]
    fn backup_target_nested_marker_uses_ordinary_handles() {
        let (_d, state, output) = fixture();
        let target = Target::open(&state, &output, "vol", "alice").unwrap();
        assert!(target.stage(&[MARK.to_vec()], false).is_err());
        let parent = platform::create_stage(&target.dir, b"parent", true).unwrap();
        drop(platform::create_stage(&parent, MARK, true).unwrap());
        let nested = platform::open(&parent, MARK).unwrap();
        assert!(nested.metadata().unwrap().is_dir());
        drop(nested);
        let dir = platform::directory(&parent, MARK).unwrap();
        drop(platform::create_stage(&dir, MARK, false).unwrap());
        let file = platform::open(&dir, MARK).unwrap();
        let reader = platform::open(&dir, MARK).unwrap();
        assert_eq!(id(&file).unwrap(), id(&reader).unwrap());
        target.check(0).unwrap();
    }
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
            assert!(component(0, name).is_err())
        }
        assert_eq!(component(0, b"\xff").is_ok(), cfg!(unix));
    }
    pub(super) fn workspace() -> tempfile::TempDir {
        // Build storage may ignore ownership on macOS. Only redirect synthetic
        // mirror fixtures, never weaken production admission for tests.
        #[cfg(target_os = "macos")]
        if let Some(dir) = std::env::var_os("STUDIOFS_BACKUP_TEST_DIR") {
            return tempfile::tempdir_in(dir).unwrap();
        }
        tempfile::tempdir_in(std::env::current_exe().unwrap().parent().unwrap()).unwrap()
    }
    pub(super) fn fixture() -> (tempfile::TempDir, PathBuf, PathBuf) {
        let d = workspace();
        let s = d.path().join("state");
        let t = d.path().join("output");
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            for path in [&s, &t] {
                std::fs::DirBuilder::new().mode(0o700).create(path).unwrap();
            }
        }
        #[cfg(windows)]
        for name in ["state", "output"] {
            platform::private_child(d.path(), name).unwrap();
        }
        (d, s, t)
    }
    #[test]
    #[cfg(unix)]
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

#[cfg(test)]
fn generation(name: &[u8], epoch: u64) -> Generation {
    Generation {
        binding: Binding {
            volume: "vol".into(),
            chain: vec![(name.to_vec(), 2)],
            kind: studiofs_meta::schema::FileType::RegularFile,
        },
        epoch,
        length: 4,
        mapping: [epoch as u8; 32],
    }
}
#[test]
fn backup_target_rename_identity() {
    assert!(same_content(&generation(b"a", 1), &generation(b"b", 1)));
    assert!(!same_content(&generation(b"a", 1), &generation(b"b", 2)));
}

use crate::backup_source::{CopyError, copy_throttled};
use sha2::{Digest, Sha256};
use studiofs_meta::{
    pg_engine::backup_source::{BackupSource, Binding, Generation},
    schema::FileType,
};

/// Raw component sequence. Never interpret a source name as a host path.
pub type Names = Vec<Vec<u8>>;

fn names(b: &Binding) -> Names {
    b.chain.iter().map(|(n, _)| n.clone()).collect()
}
fn same_content(a: &Generation, b: &Generation) -> bool {
    a.binding.volume == b.binding.volume
        && a.binding.kind == FileType::RegularFile
        && b.binding.kind == FileType::RegularFile
        && a.binding.chain.last().map(|x| x.1) == b.binding.chain.last().map(|x| x.1)
        && a.length == b.length
        && a.epoch == b.epoch
        && a.mapping == b.mapping
}
fn key(prefix: u8, path: &[Vec<u8>]) -> io::Result<Vec<u8>> {
    if path.is_empty() {
        return Err(conflict());
    }
    let mut k = vec![prefix];
    for (depth, name) in path.iter().enumerate() {
        component(depth, name)?;
        k.extend(name);
        k.push(0)
    }
    Ok(k)
}
fn remove(tx: &WriteTransaction, k: &[u8]) -> io::Result<()> {
    tx.open_table(TABLE)
        .map_err(db_error)?
        .remove(k)
        .map_err(db_error)?;
    Ok(())
}
#[derive(Serialize, Deserialize, Clone)]
struct Record {
    id: Id,
    binding: Binding,
    file: Option<(Generation, [u8; 32])>,
}
fn existing(dir: &File, name: &[u8]) -> io::Result<Option<File>> {
    match platform::open(dir, name) {
        Ok(f) => Ok(Some(f)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}
fn verify(f: &File, r: &Record) -> io::Result<()> {
    if id(f)? != r.id {
        return Err(conflict());
    }
    let m = f.metadata()?;
    match &r.file {
        None if m.is_dir() => Ok(()),
        Some((g, digest)) if m.is_file() && single_link(f)? && m.len() == g.length => {
            let mut hash = Sha256::new();
            let mut buf = [0; 65536];
            let mut reader = f;
            loop {
                let n = reader.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                hash.update(&buf[..n]);
            }
            if hash.finalize()[..] != digest[..] {
                return Err(conflict());
            }
            Ok(())
        }
        _ => Err(conflict()),
    }
}
/// A private, unpublished sibling. Drop only removes the exact inode created
/// by this attempt while its parent is still bound.
struct Stage<'a> {
    target: &'a Target,
    parent: File,
    path: Names,
    name: Vec<u8>,
    file: File,
    hash: Sha256,
    #[cfg(unix)]
    directory: bool,
}
impl Write for Stage<'_> {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.target.check(0)?;
        let n = self.file.write(b)?;
        self.hash.update(&b[..n]);
        self.target
            .metrics
            .send_modify(|m| m.written_bytes = m.written_bytes.saturating_add(n as u64));
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}
impl Drop for Stage<'_> {
    fn drop(&mut self) {
        #[cfg(test)]
        if self.target.fault == Some(Fault::InterruptedWrite) {
            return;
        }
        let _ = self.cleanup();
    }
}
impl Stage<'_> {
    fn cleanup(&self) -> io::Result<()> {
        let p = self.target.parent(&self.path)?;
        if id(&p)? != id(&self.parent)? {
            return Err(conflict());
        }
        if let Some(found) = existing(&p, &self.name)?
            && id(&found)? == id(&self.file)?
        {
            #[cfg(unix)]
            platform::unlink(&p, &self.name, self.directory)?;
            #[cfg(windows)]
            platform::unlink(&found)?;
        }
        Ok(())
    }
}
// Only lossy publications need an extra inventory row. Keep the exact
// source request separate from the observed values on this managed inode.
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct FileAttrs {
    nanos: i128,
    mode: u32,
}
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
struct AttrLoss {
    requested: FileAttrs,
    observed: FileAttrs,
}
impl FileAttrs {
    fn read(source: &BackupSource, generation: &Generation) -> io::Result<Self> {
        let (binding, attr) = source
            .attributes(&names(&generation.binding))
            .map_err(|_| conflict())?;
        if binding != generation.binding {
            return Err(conflict());
        }
        Ok(Self {
            nanos: attr.mtime.into(),
            mode: 0o600 | u32::from(attr.mode & 0o100),
        })
    }
    fn observe(self, file: &File) -> io::Result<Option<AttrLoss>> {
        let observed = Self::actual(file)?;
        // A dropped execute bit is representational loss. Never accept
        // added permissions, privilege bits or a file the owner cannot read/write.
        if observed.mode != self.mode && observed.mode != 0o600 {
            return Err(io::ErrorKind::Unsupported.into());
        }
        Ok((self != observed).then_some(AttrLoss {
            requested: self,
            observed,
        }))
    }
}
impl Target {
    fn attrs_match(&self, record: &Record, wanted: FileAttrs, file: &File) -> io::Result<bool> {
        let actual = FileAttrs::actual(file)?;
        Ok(
            match self.read::<AttrLoss>(&key(b'z', &names(&record.binding))?)? {
                Some(loss) => loss.requested == wanted && loss.observed == actual,
                None => wanted == actual,
            },
        )
    }
}
impl Target {
    fn read<T: DeserializeOwned>(&self, k: &[u8]) -> io::Result<Option<T>> {
        let tx = self.db.begin_read().map_err(db_error)?;
        let table = tx.open_table(TABLE).map_err(db_error)?;
        table
            .get(k)
            .map_err(db_error)?
            .map(|v| decode(v.value()))
            .transpose()
    }
    fn parent(&self, path: &[Vec<u8>]) -> io::Result<File> {
        self.check(0)?;
        key(b'f', path)?;
        let mut dir = self.dir.try_clone()?;
        for i in 0..path.len() - 1 {
            let rec = self
                .read::<Record>(&key(b'f', &path[..=i])?)?
                .ok_or_else(conflict)?;
            dir = platform::directory(&dir, &path[i])?;
            verify(&dir, &rec)?;
        }
        Ok(dir)
    }
    fn stage(&self, path: &[Vec<u8>], directory: bool) -> io::Result<Stage<'_>> {
        self.metrics.send_modify(|m| m.written_bytes = 0);
        let parent = self.parent(path)?;
        let name = format!(".sfs-tmp-{}", uuid::Uuid::new_v4()).into_bytes();
        #[cfg(windows)]
        {
            // Attribute refresh can follow a deferred job in the same poll.
            // Never overwrite evidence for an earlier, unbound stage.
            self.recover()?;
            self.persist(b"creating", &(path, &name))?;
        }
        let file = platform::create_stage(&parent, &name, directory)?;
        let temporary = recovery::Temporary {
            path: path.to_vec(),
            name: name.clone(),
            id: id(&file)?,
            directory,
        };
        let stage = Stage {
            target: self,
            parent,
            path: path.to_vec(),
            name,
            file,
            hash: Sha256::new(),
            #[cfg(unix)]
            directory,
        };
        #[cfg(unix)]
        if !directory && !platform::private(&stage.file.metadata()?) {
            return Err(io::ErrorKind::Unsupported.into());
        }
        #[cfg(unix)]
        self.persist(b"temporary", &temporary)?;
        #[cfg(windows)]
        {
            let tx = self.db.begin_write().map_err(db_error)?;
            put(&tx, b"temporary", &temporary)?;
            remove(&tx, b"creating")?;
            tx.commit().map_err(db_error)?;
        }
        Ok(stage)
    }
    fn replace(
        &self,
        from: &File,
        src: &[u8],
        record: &Record,
        old: Option<&[Vec<u8>]>,
        loss: Option<AttrLoss>,
    ) -> io::Result<()> {
        let path = names(&record.binding);
        let dest = self.parent(&path)?;
        let name = path.last().ok_or_else(conflict)?;
        let k = key(b'f', &path)?;
        let flags = match (self.read::<Record>(&k)?, existing(&dest, name)?) {
            (_, None) => platform::Publish::Vacant,
            (Some(prior), Some(f)) if prior.file.is_some() && record.file.is_some() => {
                verify(&f, &prior)?;
                platform::Publish::ReplaceVerified
            }
            _ => return Err(conflict()),
        };
        let file = platform::open(from, src)?;
        verify(&file, record)?;
        if id(&self.parent(old.unwrap_or(&path))?)? != id(from)?
            || id(&self.parent(&path)?)? != id(&dest)?
        {
            return Err(conflict());
        }
        #[cfg(test)]
        if self.fault == Some(Fault::Unsupported) {
            return Err(io::ErrorKind::Unsupported.into());
        }
        let intent = recovery::Intent {
            record: record.clone(),
            old: old.map(|p| p.to_vec()),
        };
        let tx = self.db.begin_write().map_err(db_error)?;
        put(&tx, b"intent", &intent)?;
        // A separate optional row keeps pre-existing serialized intents readable.
        if let Some(loss) = loss {
            put(&tx, b"attr-intent", &loss)?;
        } else {
            remove(&tx, b"attr-intent")?;
        }
        tx.commit().map_err(db_error)?;
        #[cfg(unix)]
        platform::rename(from, src, &dest, name, flags)?;
        #[cfg(windows)]
        platform::rename(&file, &dest, name, flags)?;
        platform::sync_dir(&dest)?;
        platform::sync_dir(from)?;
        #[cfg(test)]
        if self.fault == Some(Fault::AfterRename) {
            return Err(io::Error::other("interrupted"));
        }
        self.finish(&intent)
    }
    fn authorize(&self, source: &BackupSource) -> io::Result<()> {
        if source.principal() != self.owner.principal
            || source.settings().map_err(|_| conflict())?.uuid != self.owner.volume
        {
            return Err(conflict());
        }
        Ok(())
    }
    /// Materialize a validated directory under already managed parents. New
    /// directories are owner-only. Directory times change as children arrive.
    pub async fn directory(
        &mut self,
        source: &mut BackupSource,
        binding: &Binding,
    ) -> io::Result<()> {
        source.reconcile().await.map_err(|_| conflict())?;
        self.directory_at(source, binding)
    }
    fn directory_at(&self, source: &BackupSource, binding: &Binding) -> io::Result<()> {
        self.recover()?;
        let path = names(binding);
        self.authorize(source)?;
        if binding.kind != FileType::Directory
            || source.attributes(&path).map_err(|_| conflict())?.0 != *binding
        {
            return Err(conflict());
        }
        if let Some(mut prior) = self.read::<Record>(&key(b'f', &path)?)?
            && let Some(f) = existing(&self.parent(&path)?, path.last().ok_or_else(conflict)?)?
        {
            if prior.file.is_some() {
                return Err(conflict());
            }
            verify(&f, &prior)?;
            prior.binding = binding.clone();
            let tx = self.db.begin_write().map_err(db_error)?;
            put(&tx, &key(b'f', &path)?, &prior)?;
            queue::delivered(&tx, &prior)?;
            return tx.commit().map_err(db_error);
        }
        let stage = self.stage(&path, true)?;
        platform::sync_file(&stage.file)?;
        self.replace(
            &stage.parent,
            &stage.name,
            &Record {
                id: id(&stage.file)?,
                binding: binding.clone(),
                file: None,
            },
            None,
            None,
        )
    }
    // Both downloaded and locally reused bytes must be durable before
    // rechecking authorization, content and attributes at a fresh head.
    async fn sync_stage(
        &self,
        source: &mut BackupSource,
        generation: &Generation,
        file: &File,
    ) -> Result<Option<AttrLoss>, PublishError> {
        let requested = FileAttrs::read(source, generation)?;
        let loss = requested.apply(file)?;
        source.reconcile().await.map_err(|_| CopyError::Source)?;
        self.authorize(source)?;
        if source
            .file(&names(&generation.binding))
            .map_err(|_| CopyError::Source)?
            .generation()
            != generation
            || FileAttrs::read(source, generation)? != requested
            || requested.observe(file)? != loss
        {
            return Err(CopyError::Busy.into());
        }
        Ok(loss)
    }
    /// Copy into private staging, sync and revalidate before atomic publication.
    /// Restrict mode to owner read/write, retaining owner execute and file mtime.
    pub async fn copy(
        &mut self,
        source: &mut BackupSource,
        path: &[Vec<u8>],
    ) -> Result<Generation, PublishError> {
        self.recover()?;
        self.authorize(source)?;
        let (generation, stage) = copy_throttled(
            source,
            path,
            || self.stage(path, false),
            self.throttle.clone(),
        )
        .await?;
        let loss = self.sync_stage(source, &generation, &stage.file).await?;
        let record = Record {
            id: id(&stage.file)?,
            binding: generation.binding.clone(),
            file: Some((generation.clone(), stage.hash.clone().finalize().into())),
        };
        self.replace(&stage.parent, &stage.name, &record, None, loss)?;
        Ok(generation)
    }
    /// Reuse a managed file only for a verified source move with no successor
    /// at the old name. Ambiguous moves require separate copy and reconciliation.
    pub async fn move_file(
        &mut self,
        source: &mut BackupSource,
        old: &Generation,
        new: &Generation,
    ) -> io::Result<()> {
        source.reconcile().await.map_err(|_| conflict())?;
        self.move_at(source, old, new).await
    }
    async fn move_at(
        &self,
        source: &mut BackupSource,
        old: &Generation,
        new: &Generation,
    ) -> io::Result<()> {
        self.recover()?;
        if !same_content(old, new) {
            return Err(conflict());
        }
        let path = names(&old.binding);
        let parent = self.parent(&path)?;
        let mut rec = self
            .read::<Record>(&key(b'f', &path)?)?
            .ok_or_else(conflict)?;
        let (prior, _) = rec.file.as_mut().ok_or_else(conflict)?;
        if prior != old {
            return Err(conflict());
        }
        self.authorize(source)?;
        if !source.vacated(&old.binding).map_err(|_| conflict())?
            || source
                .file(&names(&new.binding))
                .map_err(|_| conflict())?
                .generation()
                != new
        {
            return Err(conflict());
        }
        let file = self.verified(&rec)?.ok_or_else(conflict)?;
        self.refresh_attrs(source, new, &mut rec, file).await?;
        if !source.vacated(&old.binding).map_err(|_| conflict())? {
            return Err(conflict());
        }
        rec.file.as_mut().ok_or_else(conflict)?.0 = new.clone();
        rec.binding = new.binding.clone();
        self.replace(
            &parent,
            path.last().ok_or_else(conflict)?,
            &rec,
            Some(&path),
            None,
        )
    }
}
/// Redacted distinction between staging/target errors and verified reads.
#[derive(Debug, thiserror::Error)]
pub enum PublishError {
    /// Source, integrity or staging failure.
    #[error(transparent)]
    Copy(#[from] CopyError),
    /// Target identity, state, sync or atomic rename failure.
    #[error("mirror target operation failed")]
    Target(#[from] io::Error),
}

#[cfg(test)]
mod publication_tests {
    use super::*;
    #[cfg(unix)]
    use std::fs as disk;
    #[cfg(unix)]
    use tests::fixture;

    pub(super) fn install(t: &Target, g: Generation, bytes: &[u8]) -> io::Result<()> {
        let mut stage = t.stage(&names(&g.binding), false)?;
        stage.write_all(bytes)?;
        platform::sync_file(&stage.file)?;
        let r = Record {
            id: id(&stage.file)?,
            binding: g.binding.clone(),
            file: Some((g, stage.hash.clone().finalize().into())),
        };
        t.replace(&stage.parent, &stage.name, &r, None, None)
    }
    #[test]
    #[cfg(unix)]
    fn backup_target_rounded_attributes() {
        let (_d, s, t) = fixture();
        let mut a = Target::open(&s, &t, "vol", "a").unwrap();
        a.fault = Some(Fault::AfterRename);
        let mut stage = a.stage(&[b"f".to_vec()], false).unwrap();
        stage.write_all(b"good").unwrap();
        let wanted = FileAttrs {
            nanos: 2_123_456_789,
            mode: 0o700,
        };
        assert!(wanted.apply(&stage.file).unwrap().is_none());
        // Simulate whole-second timestamps and a fixed owner-only mode.
        stage
            .file
            .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(2))
            .unwrap();
        fs::fchmod(&stage.file, Mode::RUSR | Mode::WUSR).unwrap();
        stage.file.sync_all().unwrap();
        let loss = wanted.observe(&stage.file).unwrap().unwrap();
        let g = generation(b"f", 1);
        let r = Record {
            id: id(&stage.file).unwrap(),
            binding: g.binding.clone(),
            file: Some((g, stage.hash.clone().finalize().into())),
        };
        assert!(!a.attrs_match(&r, wanted, &stage.file).unwrap());
        assert!(
            a.replace(&stage.parent, &stage.name, &r, None, Some(loss))
                .is_err()
        );
        drop(stage);
        drop(a);
        let a = Target::open(&s, &t, "vol", "a").unwrap();
        let file = a.verified(&r).unwrap().unwrap();
        assert!(a.metrics().borrow().attribute_loss);
        assert!(a.attrs_match(&r, wanted, &file).unwrap());
        assert!(
            !a.attrs_match(
                &r,
                FileAttrs {
                    nanos: wanted.nanos + 1,
                    ..wanted
                },
                &file
            )
            .unwrap()
        );
        assert!(
            !a.attrs_match(
                &r,
                FileAttrs {
                    mode: 0o600,
                    ..wanted
                },
                &file
            )
            .unwrap()
        );
        file.set_modified(std::time::UNIX_EPOCH).unwrap();
        assert!(!a.attrs_match(&r, wanted, &file).unwrap());
        let other = a.stage(&[b"f".to_vec()], false).unwrap();
        fs::fchmod(&other.file, Mode::RWXU | Mode::ROTH).unwrap();
        assert_eq!(
            wanted.observe(&other.file).err().unwrap().kind(),
            io::ErrorKind::Unsupported
        );
        drop(other);
        assert_eq!(disk::read(t.join("f")).unwrap(), b"good");
        install(&a, generation(b"f", 2), b"next").unwrap();
        a.refresh_counts().unwrap();
        assert!(!a.metrics().borrow().attribute_loss);
    }
    #[test]
    #[cfg(unix)]
    fn backup_target_unsafe_fixed_mode_preserves_prior_file() {
        let (_d, s, t) = fixture();
        let a = Target::open(&s, &t, "vol", "a").unwrap();
        install(&a, generation(b"f", 1), b"good").unwrap();
        drop(a);
        let marker = File::open(t.join(".studiofs-backup")).unwrap();
        fs::fchmod(&marker, Mode::RUSR | Mode::WUSR | Mode::ROTH).unwrap();
        assert_eq!(
            Target::open(&s, &t, "vol", "a").err().unwrap().kind(),
            io::ErrorKind::Unsupported
        );
        assert_eq!(disk::read(t.join("f")).unwrap(), b"good");
        fs::fchmod(&marker, Mode::RUSR | Mode::WUSR).unwrap();
        Target::open(&s, &t, "vol", "a").unwrap();
    }
    #[test]
    #[cfg(unix)]
    fn backup_target_atomic() {
        let (_d, s, t) = fixture();
        let a = Target::open(&s, &t, "vol", "a").unwrap();
        let path = t.join("f");
        install(&a, generation(b"f", 1), b"good").unwrap();
        let mut prior = File::open(&path).unwrap();
        assert!(install(&a, generation(b"f", 2), b"ba").is_err());
        assert_eq!(disk::read(&path).unwrap(), b"good");
        install(&a, generation(b"f", 2), b"next").unwrap();
        let mut bytes = vec![];
        prior.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"good");
        assert_eq!(disk::read(&path).unwrap(), b"next");
        disk::write(&path, b"user").unwrap();
        assert!(install(&a, generation(b"f", 3), b"nope").is_err());
        assert_eq!(disk::read(&path).unwrap(), b"user");
        assert_eq!(disk::read_dir(t).unwrap().count(), 2);
    }
    #[test]
    #[cfg(unix)]
    fn backup_target_escape_and_collisions() {
        let (d, s, t) = fixture();
        let a = Target::open(&s, &t, "vol", "a").unwrap();
        let sentinel = d.path().join("sentinel");
        disk::write(&sentinel, b"safe").unwrap();
        std::os::unix::fs::symlink(&sentinel, t.join("f")).unwrap();
        assert!(install(&a, generation(b"f", 1), b"oops").is_err());
        std::os::unix::fs::symlink(d.path(), t.join("parent")).unwrap();
        assert!(
            a.stage(&[b"parent".to_vec(), b"sentinel".to_vec()], false)
                .is_err()
        );
        assert_eq!(disk::read(&sentinel).unwrap(), b"safe");
        let stage = a.stage(&[b"x".to_vec()], false).unwrap();
        let name = t.join(std::ffi::OsStr::from_bytes(&stage.name));
        disk::remove_file(&name).unwrap();
        disk::write(&name, b"foreign").unwrap();
        drop(stage);
        assert_eq!(disk::read(name).unwrap(), b"foreign");
    }
    #[cfg(unix)]
    use std::os::unix::ffi::OsStrExt;
}

#[cfg(test)]
#[derive(PartialEq, Eq)]
enum Fault {
    Unsupported,
    InterruptedWrite,
    AfterRename,
}

#[cfg(test)]
mod recovery_tests {
    use super::*;
    #[test]
    fn backup_target_recover_interrupted_stage() {
        let (_d, s, t) = tests::fixture();
        let mut a = Target::open(&s, &t, "vol", "a").unwrap();
        publication_tests::install(&a, generation(b"f", 1), b"good").unwrap();
        a.receive(0, 1, &[Work::Copy(generation(b"f", 2))]).unwrap();
        a.fault = Some(Fault::InterruptedWrite);
        let mut stage = a.stage(&[b"f".to_vec()], false).unwrap();
        stage.write_all(b"ba").unwrap();
        drop(stage);
        drop(a);
        assert_eq!(std::fs::read_dir(&t).unwrap().count(), 3);
        let mut a = Target::open(&s, &t, "vol", "a").unwrap();
        assert_eq!(std::fs::read_dir(&t).unwrap().count(), 2);
        a.fault = Some(Fault::Unsupported);
        assert_eq!(
            publication_tests::install(&a, generation(b"f", 2), b"next")
                .unwrap_err()
                .kind(),
            io::ErrorKind::Unsupported
        );
        assert_eq!(std::fs::read(t.join("f")).unwrap(), b"good");
        assert_eq!(a.pending(2).unwrap().len(), 1);
    }
    #[test]
    fn backup_target_recover_post_rename() {
        let (_d, s, t) = tests::fixture();
        let mut a = Target::open(&s, &t, "vol", "a").unwrap();
        let g = generation(b"f", 1);
        a.receive(0, 1, &[Work::Copy(g.clone())]).unwrap();
        a.fault = Some(Fault::AfterRename);
        assert!(publication_tests::install(&a, g.clone(), b"good").is_err());
        assert_eq!(std::fs::read(t.join("f")).unwrap(), b"good");
        drop(a);
        let a = Target::open(&s, &t, "vol", "a").unwrap();
        assert!(a.pending(2).unwrap().is_empty());
        assert!(
            a.read::<Record>(&key(b'f', &names(&g.binding)).unwrap())
                .unwrap()
                .is_some()
        );
    }
}
mod queue;
pub use queue::*;

mod recovery;

#[test]
fn backup_target_repair_missing() {
    let (_d, s, t) = tests::fixture();
    let a = Target::open(&s, &t, "vol", "a").unwrap();
    let g = generation(b"f", 1);
    publication_tests::install(&a, g.clone(), b"good").unwrap();
    std::fs::remove_file(t.join("f")).unwrap();
    publication_tests::install(&a, g, b"good").unwrap();
    assert_eq!(std::fs::read(t.join("f")).unwrap(), b"good");
}
mod reconcile;
pub use reconcile::*;

#[cfg(test)]
mod contract_tests {
    use super::*;

    #[test]
    fn backup_target_component_boundaries_and_client_overlap() {
        assert!(component(0, &[b'a'; 255]).is_ok());
        assert!(component(0, &[b'a'; 256]).is_err());
        let (_d, state, target) = tests::fixture();
        let child = target.join("child");
        std::fs::create_dir(&child).unwrap();
        // Disjoint inventory alone is insufficient in either direction.
        for (client, output) in [(&target, &child), (&child, &target)] {
            assert!(Target::open_for_client(client, &state, output, "vol", "*").is_err());
            assert!(!output.join(".studiofs-backup").exists());
        }
        assert_eq!(std::fs::read_dir(state).unwrap().count(), 0);
    }

    #[test]
    fn backup_target_interrupted_managed_rename_carries_loss() {
        let (_d, state, output) = tests::fixture();
        let open = || Target::open(&state, &output, "vol", "*").unwrap();
        let mut target = open();
        let old = generation(b"old", 1);
        let path = names(&old.binding);
        let mut stage = target.stage(&path, false).unwrap();
        stage.write_all(b"good").unwrap();
        stage.file.sync_all().unwrap();
        let actual = FileAttrs::actual(&stage.file).unwrap();
        let wanted = FileAttrs {
            nanos: actual.nanos + 1,
            ..actual
        };
        let loss = wanted.observe(&stage.file).unwrap().unwrap();
        let mut record = Record {
            id: id(&stage.file).unwrap(),
            binding: old.binding.clone(),
            file: Some((old, stage.hash.clone().finalize().into())),
        };
        target
            .replace(&stage.parent, &stage.name, &record, None, Some(loss))
            .unwrap();
        drop(stage);
        let new = generation(b"new", 1);
        record.binding = new.binding.clone();
        record.file.as_mut().unwrap().0 = new;
        target.fault = Some(Fault::AfterRename);
        let parent = target.parent(&path).unwrap();
        assert!(
            target
                .replace(&parent, b"old", &record, Some(&path), None)
                .is_err()
        );
        drop(parent);
        drop(target);

        let target = open();
        assert!(!output.join("old").exists());
        assert_eq!(std::fs::read(output.join("new")).unwrap(), b"good");
        let file = target.verified(&record).unwrap().unwrap();
        assert!(target.attrs_match(&record, wanted, &file).unwrap());
        assert!(target.metrics().borrow().attribute_loss);
        assert!(
            target
                .read::<Record>(&key(b'f', &path).unwrap())
                .unwrap()
                .is_none()
        );
        assert!(
            target
                .read::<AttrLoss>(&key(b'z', &path).unwrap())
                .unwrap()
                .is_none()
        );
        assert!(
            target
                .read::<Record>(&key(b'f', &names(&record.binding)).unwrap())
                .unwrap()
                .is_some_and(|r| r.id == record.id)
        );
        assert!(
            target
                .read::<recovery::Intent>(b"intent")
                .unwrap()
                .is_none()
        );
        assert!(target.read::<AttrLoss>(b"attr-intent").unwrap().is_none());
    }
}
