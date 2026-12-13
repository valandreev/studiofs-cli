use std::sync::Arc;

use studiofs_meta::Ino;
use studiofs_vfs::DirectoryEnumerationObservation;
use winfsp::filesystem::{DirBufferLock, DirInfo, FileInfo, WideNameInfo};

use crate::context::MAX_WINDOWS_COMPONENT_UTF16_UNITS;

pub(super) type CachedDirInfo = DirInfo<MAX_WINDOWS_COMPONENT_UTF16_UNITS>;

pub(super) struct DirectorySnapshotChild {
    file_info: FileInfo,
    name_offset: usize,
    name_len: usize,
}

impl DirectorySnapshotChild {
    pub(super) fn new(names: &mut Vec<u16>, name: &[u16], file_info: FileInfo) -> Self {
        let name_offset = names.len();
        names.extend_from_slice(name);
        Self {
            file_info,
            name_offset,
            name_len: name.len(),
        }
    }

    pub(super) fn accounted_bytes(child_count: usize, name_units: usize) -> usize {
        std::mem::size_of::<Self>()
            .saturating_mul(child_count)
            .saturating_add(name_units.saturating_mul(std::mem::size_of::<u16>()))
    }

    pub(super) fn write_to(
        &self,
        names: &[u16],
        dir_info: &mut CachedDirInfo,
        lock: &DirBufferLock<'_>,
    ) -> winfsp::Result<()> {
        let name = &names[self.name_offset..self.name_offset + self.name_len];
        prepare_directory_entry(dir_info, name, self.file_info.clone())?;
        lock.write(dir_info)
    }
}

pub(super) fn prepare_directory_entry(
    dir_info: &mut CachedDirInfo,
    name: &[u16],
    file_info: FileInfo,
) -> winfsp::Result<()> {
    dir_info.set_name_raw(name)?;
    *dir_info.file_info_mut() = file_info;
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct DirectorySnapshotCacheKey {
    ino: Ino,
}

impl DirectorySnapshotCacheKey {
    pub(super) fn new(ino: Ino) -> Self {
        Self { ino }
    }

    #[cfg(test)]
    pub(super) fn for_test(ino: Ino) -> Self {
        Self { ino }
    }
}

struct DirectorySnapshotEntries {
    dot: FileInfo,
    dotdot: Option<FileInfo>,
    children: Vec<DirectorySnapshotChild>,
    child_names: Vec<u16>,
}

pub(super) struct DirectorySnapshot {
    entries: DirectorySnapshotEntries,
    children_len: usize,
    byte_size: usize,
}

impl DirectorySnapshot {
    pub(super) fn fixed_byte_size(has_dotdot: bool) -> usize {
        std::mem::size_of::<CachedDirInfo>().saturating_mul(1 + usize::from(has_dotdot))
    }

    pub(super) fn new(
        dot: FileInfo,
        dotdot: Option<FileInfo>,
        children: Vec<DirectorySnapshotChild>,
        child_names: Vec<u16>,
    ) -> Self {
        let children_len = children.len();
        let fixed_byte_size = Self::fixed_byte_size(dotdot.is_some());
        let child_entry_bytes =
            DirectorySnapshotChild::accounted_bytes(children.len(), child_names.len());
        let byte_size = fixed_byte_size.saturating_add(child_entry_bytes);
        Self {
            entries: DirectorySnapshotEntries {
                dot,
                dotdot,
                children,
                child_names,
            },
            children_len,
            byte_size,
        }
    }

    pub(super) fn byte_size(&self) -> usize {
        self.byte_size
    }

    pub(super) fn children_len(&self) -> usize {
        self.children_len
    }

    pub(super) fn write_to(&self, lock: &DirBufferLock<'_>) -> winfsp::Result<()> {
        let entries = &self.entries;
        let mut dir_info = CachedDirInfo::new();
        prepare_directory_entry(&mut dir_info, &[46], entries.dot.clone())?;
        lock.write(&mut dir_info)?;
        if let Some(dotdot) = &entries.dotdot {
            prepare_directory_entry(&mut dir_info, &[46, 46], dotdot.clone())?;
            lock.write(&mut dir_info)?;
        }
        for child in &entries.children {
            child.write_to(&entries.child_names, &mut dir_info, lock)?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn empty_for_test(byte_size: usize) -> Arc<Self> {
        Arc::new(Self {
            entries: DirectorySnapshotEntries {
                dot: FileInfo::default(),
                dotdot: None,
                children: Vec::new(),
                child_names: Vec::new(),
            },
            children_len: 0,
            byte_size,
        })
    }
}

#[derive(Default)]
pub(super) struct DirectorySnapshotCache(
    studiofs_bridge::directory_cache::DirectorySnapshotCache<
        DirectorySnapshot,
        DirectoryEnumerationObservation,
    >,
);

impl DirectorySnapshotCache {
    #[cfg(test)]
    pub(super) fn new(entries: usize, bytes: usize) -> Self {
        Self(studiofs_bridge::directory_cache::DirectorySnapshotCache::new(entries, bytes))
    }
    pub(super) fn byte_budget_if_enabled(&self) -> Option<usize> {
        self.0.byte_budget_if_enabled()
    }
    pub(super) fn lookup(
        &self,
        key: &DirectorySnapshotCacheKey,
        observation: DirectoryEnumerationObservation,
    ) -> Option<Arc<DirectorySnapshot>> {
        self.0
            .lookup(&key.ino, observation.namespace_epoch, observation)
    }
    pub(super) fn insert(
        &self,
        key: DirectorySnapshotCacheKey,
        observation: DirectoryEnumerationObservation,
        snapshot: Arc<DirectorySnapshot>,
    ) -> bool {
        let bytes = snapshot.byte_size();
        self.0.insert(
            key.ino,
            observation.namespace_epoch,
            observation,
            snapshot,
            bytes,
        )
    }
    pub(super) fn note_stale_build(&self) {
        self.0.note_stale_build();
    }
    #[cfg(test)]
    pub(super) fn snapshot(
        &self,
    ) -> studiofs_bridge::directory_cache::DirectorySnapshotCacheSnapshot {
        self.0.snapshot()
    }
}
