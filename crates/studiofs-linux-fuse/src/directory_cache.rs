//! Session-wide directory snapshot cache, mirroring the WinFSP bridge.

use std::sync::Arc;

use studiofs_meta::{DirEntry, Ino};
use studiofs_vfs::DirectoryEnumerationObservation;

/// Immutable names, inode numbers, and file types for one enumeration.
pub(crate) type DirectorySnapshot = Arc<[DirEntry]>;

pub(crate) fn snapshot_byte_size(entries: &[DirEntry]) -> usize {
    // Arc's strong and weak counters precede the entry array.
    let allocation =
        std::mem::size_of_val(entries).saturating_add(2 * std::mem::size_of::<usize>());
    entries.iter().fold(allocation, |bytes, entry| {
        bytes.saturating_add(entry.name.capacity())
    })
}

/// Linux dirents carry only inode and file type, so attribute-only changes
/// cannot stale a snapshot; every other observation field still must match.
pub(crate) fn linux_observation(
    observation: DirectoryEnumerationObservation,
) -> DirectoryEnumerationObservation {
    DirectoryEnumerationObservation {
        attribute_generation: 0,
        ..observation
    }
}

#[derive(Default)]
pub(crate) struct DirectorySnapshotCache(
    studiofs_bridge::directory_cache::DirectorySnapshotCache<
        [DirEntry],
        DirectoryEnumerationObservation,
    >,
);

impl DirectorySnapshotCache {
    #[cfg(test)]
    pub(crate) fn new(entries: usize, bytes: usize) -> Self {
        Self(studiofs_bridge::directory_cache::DirectorySnapshotCache::new(entries, bytes))
    }
    pub(crate) fn lookup(
        &self,
        ino: Ino,
        observation: DirectoryEnumerationObservation,
    ) -> Option<DirectorySnapshot> {
        self.0.lookup(
            &ino,
            observation.namespace_epoch,
            linux_observation(observation),
        )
    }
    pub(crate) fn insert(
        &self,
        ino: Ino,
        observation: DirectoryEnumerationObservation,
        snapshot: DirectorySnapshot,
    ) -> bool {
        let bytes = snapshot_byte_size(&snapshot);
        self.0.insert(
            ino,
            observation.namespace_epoch,
            linux_observation(observation),
            snapshot,
            bytes,
        )
    }
    #[cfg(test)]
    pub(crate) fn occupancy(&self) -> (usize, usize) {
        let state = self.0.snapshot();
        (state.occupancy_entries, state.occupancy_bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use studiofs_meta::FileType;

    fn observation(
        namespace_epoch: u64,
        directory_generation: u64,
    ) -> DirectoryEnumerationObservation {
        DirectoryEnumerationObservation {
            namespace_epoch,
            directory_generation,
            attribute_generation: 0,
            acl_epoch: 0,
            acl_namespace_epoch: 0,
            access_level: 0,
        }
    }

    fn snapshot(names: &[&[u8]]) -> DirectorySnapshot {
        names
            .iter()
            .enumerate()
            .map(|(index, name)| DirEntry {
                name: name.to_vec(),
                ino: index as Ino + 10,
                kind: FileType::RegularFile,
            })
            .collect()
    }

    #[test]
    fn byte_budget_counts_entry_array_names_and_arc_counters() {
        let built: DirectorySnapshot = (0..3)
            .map(|_| {
                let mut name = Vec::with_capacity(128);
                name.extend_from_slice(b"a");
                DirEntry {
                    name,
                    ino: 10,
                    kind: FileType::RegularFile,
                }
            })
            .collect();
        let names: usize = built.iter().map(|entry| entry.name.capacity()).sum();
        let expected =
            3 * std::mem::size_of::<DirEntry>() + names + 2 * std::mem::size_of::<usize>();
        let too_small = DirectorySnapshotCache::new(64, expected - 1);
        assert!(
            !too_small.insert(7, observation(1, 1), Arc::clone(&built)),
            "a snapshot exceeding the full allocation budget must be rejected"
        );
        let exact = DirectorySnapshotCache::new(64, expected);
        assert!(exact.insert(7, observation(1, 1), built));
        assert_eq!(exact.occupancy(), (1, expected));
    }

    #[test]
    fn regressed_epoch_preserves_newer_cached_snapshot() {
        let cache = DirectorySnapshotCache::default();
        let built = snapshot(&[b"new"]);
        assert!(cache.insert(7, observation(2, 1), Arc::clone(&built)));
        assert!(cache.lookup(7, observation(1, 1)).is_none());
        assert!(!cache.insert(7, observation(1, 1), snapshot(&[b"old"])));
        assert!(Arc::ptr_eq(
            &cache.lookup(7, observation(2, 1)).unwrap(),
            &built
        ));
    }

    #[test]
    fn reuses_matching_observation_and_ignores_attribute_generation() {
        let cache = DirectorySnapshotCache::default();
        let built = snapshot(&[b"a", b"b"]);
        assert!(cache.insert(7, observation(1, 1), Arc::clone(&built)));
        let mut attr_changed = observation(1, 1);
        attr_changed.attribute_generation = 99;
        let hit = cache
            .lookup(7, attr_changed)
            .expect("attribute change keeps dirents valid");
        assert!(Arc::ptr_eq(&hit, &built));
    }

    #[test]
    fn invalidates_on_directory_generation_and_namespace_epoch() {
        let cache = DirectorySnapshotCache::default();
        cache.insert(7, observation(1, 1), snapshot(&[b"a"]));
        cache.insert(8, observation(1, 1), snapshot(&[b"b"]));
        assert!(cache.lookup(7, observation(1, 2)).is_none());
        assert_eq!(cache.occupancy().0, 1, "stale entry is dropped on lookup");
        assert!(cache.lookup(8, observation(2, 1)).is_none());
        assert_eq!(cache.occupancy(), (0, 0), "newer epoch clears the cache");
        assert!(
            !cache.insert(8, observation(1, 1), snapshot(&[b"b"])),
            "a build from a regressed epoch is not admitted"
        );
    }

    #[test]
    fn enforces_entry_and_byte_budgets_with_lru_eviction() {
        let one = snapshot_byte_size(&snapshot(&[b"a"]));
        let cache = DirectorySnapshotCache::new(2, one * 2);
        cache.insert(1, observation(1, 1), snapshot(&[b"a"]));
        cache.insert(2, observation(1, 1), snapshot(&[b"b"]));
        assert!(cache.lookup(1, observation(1, 1)).is_some());
        cache.insert(3, observation(1, 1), snapshot(&[b"c"]));
        assert!(
            cache.lookup(2, observation(1, 1)).is_none(),
            "LRU entry evicted"
        );
        assert!(cache.lookup(1, observation(1, 1)).is_some());
        assert_eq!(cache.occupancy(), (2, one * 2));
        assert!(
            !cache.insert(4, observation(1, 1), snapshot(&[b"a", b"b", b"c"])),
            "oversized snapshots are never admitted"
        );
        assert!(!DirectorySnapshotCache::new(0, usize::MAX).insert(
            1,
            observation(1, 1),
            snapshot(&[b"a"])
        ));
    }
}
