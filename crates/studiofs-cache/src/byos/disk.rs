//! One exclusive owner per root. Reconstruct the LRU from file sizes on open.
//! Validate content lazily. A crash can lose a hit, never an ordinary payload.
use super::{CHUNK, Key};
use lru::LruCache;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

const HEADER: u64 = 32;

pub(super) struct Disk {
    root: PathBuf,
    by_owner: std::collections::BTreeSet<Key>,
    _lock: File,
    entries: LruCache<Key, u64>,
    limit: usize,
    budget: u64,
    pub usage: u64,
}

fn directory(path: &Path) -> io::Result<()> {
    match fs::create_dir(path) {
        Err(e)
            if e.kind() == io::ErrorKind::AlreadyExists && fs::symlink_metadata(path)?.is_dir() =>
        {
            Ok(())
        }
        other => other,
    }
}

fn checksum(key: &Key, bytes: &[u8]) -> [u8; 32] {
    Sha256::new()
        .chain_update(key.as_bytes())
        .chain_update(bytes)
        .finalize()
        .into()
}

impl Disk {
    pub fn open(root: &Path, budget: u64, limit: usize) -> io::Result<Self> {
        let root = root.join("byos");
        directory(&root)?;
        let lock = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(root.join("owner.lock"))?;
        lock.try_lock()?;
        let mut disk = Self {
            root,
            by_owner: Default::default(),
            _lock: lock,
            entries: LruCache::unbounded(),
            limit,
            budget,
            usage: 0,
        };
        for shard in fs::read_dir(&disk.root)? {
            let shard = shard?;
            let name = shard.file_name();
            let Some(prefix) = name.to_str() else {
                continue;
            };
            if prefix.len() != 2 || !prefix.bytes().all(|b| b.is_ascii_hexdigit()) {
                continue;
            }
            if !shard.file_type()?.is_dir() {
                return Err(io::ErrorKind::InvalidData.into());
            }
            for entry in fs::read_dir(shard.path())? {
                let entry = entry?;
                if !entry.file_type()?.is_file() {
                    continue;
                }
                let Some(key) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                if key == "pending" {
                    fs::remove_file(entry.path())?;
                    continue;
                }
                // Legacy opaque keys still count toward the LRU budget.
                if !matches!(key.len(), 64 | 128)
                    || !key.starts_with(prefix)
                    || !key.bytes().all(|b| matches!(b,b'0'..=b'9'|b'a'..=b'f'))
                {
                    continue;
                }
                let len = entry.metadata()?.len();
                if !(HEADER + 1..=HEADER + CHUNK).contains(&len) || !disk.make_room(len)? {
                    fs::remove_file(entry.path())?;
                    continue;
                }
                disk.track(key, len);
            }
        }
        Ok(disk)
    }

    fn path(&self, key: &Key) -> PathBuf {
        self.root.join(&key[..2]).join(key)
    }

    fn track(&mut self, key: Key, len: u64) {
        self.by_owner.insert(key.clone());
        self.entries.put(key, len);
        self.usage += len;
    }

    pub(super) fn keys(&self) -> Vec<Key> {
        self.by_owner.iter().cloned().collect()
    }

    fn remove(&mut self, key: &Key) -> io::Result<()> {
        match fs::remove_file(self.path(key)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        if let Some(len) = self.entries.pop(key) {
            self.by_owner.remove(key);
            self.usage -= len;
        }
        Ok(())
    }

    pub fn reclaim(&mut self, prefix: &str) -> io::Result<bool> {
        let keys: Vec<_> = self
            .by_owner
            .range(prefix.to_owned()..)
            .take_while(|key| key.starts_with(prefix))
            .filter(|key| key.len() == 128)
            .take(9)
            .cloned()
            .collect();
        for key in keys.iter().take(8) {
            self.remove(key)?;
        }
        Ok(keys.len() > 8)
    }

    fn make_room(&mut self, len: u64) -> io::Result<bool> {
        if len > self.budget || self.limit == 0 {
            return Ok(false);
        }
        while self.usage > self.budget - len || self.entries.len() >= self.limit {
            let key = self.entries.peek_lru().unwrap().0.clone();
            self.remove(&key)?;
        }
        Ok(true)
    }

    pub fn set_budget(&mut self, budget: u64) -> io::Result<u64> {
        self.budget = budget;
        while self.usage > budget {
            let key = self.entries.peek_lru().unwrap().0.clone();
            self.remove(&key)?;
        }
        Ok(self.usage)
    }

    pub fn get(&mut self, key: &Key, len: u64) -> io::Result<Option<bytes::Bytes>> {
        let Some(&stored) = self.entries.get(key) else {
            return Ok(None);
        };
        let path = self.path(key);
        if stored == len + HEADER
            && fs::symlink_metadata(&path).is_ok_and(|m| m.is_file() && m.len() == stored)
        {
            let mut data = vec![0; stored as usize];
            if File::open(path)?.read_exact(&mut data).is_ok()
                && data[..32] == checksum(key, &data[32..])
            {
                return Ok(Some(bytes::Bytes::from(data).slice(32..)));
            }
        }
        self.remove(key)?;
        Ok(None)
    }

    pub fn put(&mut self, key: Key, data: &[u8]) -> io::Result<()> {
        let len = data.len() as u64 + HEADER;
        if self.entries.contains(&key) || !self.make_room(len)? {
            return Ok(());
        }
        let path = self.path(&key);
        let shard = path.parent().unwrap();
        directory(shard)?;
        let tmp = shard.join("pending");
        let mut file = File::create_new(&tmp)?;
        let result = (|| {
            file.write_all(&checksum(&key, data))?;
            file.write_all(data)?;
            drop(file);
            fs::rename(&tmp, path)
        })();
        if let Err(e) = result {
            fs::remove_file(tmp)?;
            return Err(e);
        }
        self.track(key, len);
        Ok(())
    }
}

/// Bounded removal of disposable chunks left by an earlier mount.
pub struct Recovery {
    disk: std::sync::Arc<parking_lot::Mutex<Disk>>,
    keys: Vec<Key>,
}

impl super::RangeCache {
    /// Take the initial inventory once, after verifying the complete active
    /// set. Later attaches can fill the cache without racing a stale sweep.
    pub fn recover(
        &self,
        volume: uuid::Uuid,
        active: impl Iterator<Item = (uuid::Uuid, std::num::NonZeroU64)>,
    ) -> Option<Recovery> {
        let mut keys = self.startup.lock().take()?;
        if keys.is_empty() {
            return None;
        }
        let keep: std::collections::HashSet<_> = active
            .map(|(id, generation)| super::Attachment::new(volume, id, generation).prefix())
            .collect();
        // Old opaque keys can never be hits for an owner-prefixed request.
        keys.retain(|key| key.len() != 128 || !keep.contains(&key[..64]));
        (!keys.is_empty()).then(|| Recovery {
            disk: self.disk.clone(),
            keys,
        })
    }
}

impl Recovery {
    /// Delete at most one batch off the executor. An interrupted sweep is
    /// reconstructed by the next open, even after the last binding is gone.
    pub async fn next_batch(&mut self) -> io::Result<bool> {
        let disk = self.disk.clone();
        let keys = self.keys.split_off(self.keys.len().saturating_sub(8));
        tokio::task::spawn_blocking(move || {
            let mut disk = disk.lock();
            for key in keys {
                disk.remove(&key)?;
            }
            Ok::<_, io::Error>(())
        })
        .await
        .map_err(io::Error::other)??;
        Ok(!self.keys.is_empty())
    }
}
