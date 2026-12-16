//! Epoch-aware, byte- and entry-bounded directory snapshots shared by native bridges.
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tracing::trace;

const DEFAULT_ENTRY_BUDGET: usize = 64;
const DEFAULT_BYTE_BUDGET: usize = 4 * 1024 * 1024;

/// Counters, occupancy, and budgets of a [`DirectorySnapshotCache`] at one instant.
#[derive(Debug, Clone, Copy, Default)]
pub struct DirectorySnapshotCacheSnapshot {
    /// Lookups served from the cache.
    pub hits: u64,
    /// Lookups that found no usable snapshot.
    pub misses: u64,
    /// Snapshots dropped to stay within the entry or byte budget.
    pub evictions: u64,
    /// Cached snapshots dropped as stale, plus builds rejected as stale.
    pub invalidations: u64,
    /// Snapshots currently cached.
    pub occupancy_entries: usize,
    /// Sum of the caller-reported sizes of the cached snapshots.
    pub occupancy_bytes: usize,
    /// Maximum number of cached snapshots; zero disables admission.
    pub entry_budget: usize,
    /// Maximum total of caller-reported snapshot sizes.
    pub byte_budget: usize,
}

struct DirectorySnapshotCacheEntry<T: ?Sized, O> {
    observation: O,
    snapshot: Arc<T>,
    byte_size: usize,
}

struct DirectorySnapshotCacheState<T: ?Sized, O> {
    entries: HashMap<u64, DirectorySnapshotCacheEntry<T, O>>,
    lru: VecDeque<u64>,
    last_namespace_epoch: Option<u64>,
    hits: u64,
    misses: u64,
    evictions: u64,
    invalidations: u64,
    occupancy_bytes: usize,
}

impl<T: ?Sized, O> DirectorySnapshotCacheState<T, O> {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            lru: VecDeque::new(),
            last_namespace_epoch: None,
            hits: 0,
            misses: 0,
            evictions: 0,
            invalidations: 0,
            occupancy_bytes: 0,
        }
    }
}

/// LRU cache of directory snapshots keyed by inode.
///
/// An entry is served only for the namespace epoch and the observation `O` it
/// was built from.
pub struct DirectorySnapshotCache<T: ?Sized, O> {
    state: Mutex<DirectorySnapshotCacheState<T, O>>,
    entry_budget: usize,
    byte_budget: usize,
}

impl<T: ?Sized, O: Eq> Default for DirectorySnapshotCache<T, O> {
    fn default() -> Self {
        Self::new(DEFAULT_ENTRY_BUDGET, DEFAULT_BYTE_BUDGET)
    }
}

impl<T: ?Sized, O: Eq> DirectorySnapshotCache<T, O> {
    /// Create an empty cache; an `entry_budget` of zero disables admission.
    pub fn new(entry_budget: usize, byte_budget: usize) -> Self {
        Self {
            state: Mutex::new(DirectorySnapshotCacheState::new()),
            entry_budget,
            byte_budget,
        }
    }

    /// Return the byte budget, or `None` when a zero entry budget disables admission.
    pub fn byte_budget_if_enabled(&self) -> Option<usize> {
        (self.entry_budget != 0).then_some(self.byte_budget)
    }

    /// Return the snapshot cached for `key` if it matches `epoch` and `observation`.
    ///
    /// A newer `epoch` clears the whole cache, an older one always misses, and a
    /// differing `observation` drops the entry.
    pub fn lookup(&self, key: &u64, epoch: u64, observation: O) -> Option<Arc<T>> {
        let mut state = self.state.lock();
        if !Self::prepare_namespace_epoch(&mut state, epoch) {
            state.misses = state.misses.saturating_add(1);
            trace!(
                target: "studiofs_bridge::directory_snapshot_cache_miss",
                ino = key,
                requested_namespace_epoch = epoch,
                current_namespace_epoch = state.last_namespace_epoch,
                "directory snapshot cache miss for stale namespace epoch"
            );
            return None;
        }
        let hit = state.entries.get(key).and_then(|entry| {
            (entry.observation == observation).then(|| Arc::clone(&entry.snapshot))
        });
        if let Some(snapshot) = hit {
            state.hits = state.hits.saturating_add(1);
            Self::touch_lru(&mut state.lru, key);
            trace!(
                target: "studiofs_bridge::directory_snapshot_cache_hit",
                ino = key,
                "directory snapshot cache hit"
            );
            return Some(snapshot);
        }

        if let Some(stale) = state.entries.remove(key) {
            state.occupancy_bytes = state.occupancy_bytes.saturating_sub(stale.byte_size);
            Self::remove_lru(&mut state.lru, key);
            state.invalidations = state.invalidations.saturating_add(1);
            trace!(
                target: "studiofs_bridge::directory_snapshot_cache_invalidation",
                ino = key,
                "directory snapshot cache invalidation"
            );
        }

        state.misses = state.misses.saturating_add(1);
        trace!(
            target: "studiofs_bridge::directory_snapshot_cache_miss",
            ino = key,
            "directory snapshot cache miss"
        );
        None
    }

    /// Cache `snapshot` for `key`, evicting the oldest entries to fit the budgets.
    ///
    /// `byte_size` is the size charged to the byte budget. Returns `false` without
    /// caching when `epoch` is stale, admission is disabled, or `byte_size` alone
    /// exceeds the byte budget.
    pub fn insert(
        &self,
        key: u64,
        epoch: u64,
        observation: O,
        snapshot: Arc<T>,
        byte_size: usize,
    ) -> bool {
        let mut state = self.state.lock();
        if !Self::prepare_namespace_epoch(&mut state, epoch) {
            state.invalidations = state.invalidations.saturating_add(1);
            trace!(
                target: "studiofs_bridge::directory_snapshot_cache_invalidation",
                ino = key,
                requested_namespace_epoch = epoch,
                current_namespace_epoch = state.last_namespace_epoch,
                "directory snapshot cache admission rejected for stale namespace epoch"
            );
            return false;
        }
        if self.byte_budget_if_enabled().is_none() {
            trace!(
                target: "studiofs_bridge::directory_snapshot_cache_admission_rejected",
                ino = key,
                "directory snapshot cache admission rejected because entry budget is zero"
            );
            return false;
        }
        if byte_size > self.byte_budget {
            trace!(
                target: "studiofs_bridge::directory_snapshot_cache_admission_rejected",
                ino = key,
                byte_size,
                byte_budget = self.byte_budget,
                "directory snapshot cache admission rejected because snapshot exceeds byte budget"
            );
            return false;
        }

        if let Some(previous) = state.entries.remove(&key) {
            state.occupancy_bytes = state.occupancy_bytes.saturating_sub(previous.byte_size);
            Self::remove_lru(&mut state.lru, &key);
        }

        while state.entries.len() >= self.entry_budget
            || state.occupancy_bytes.saturating_add(byte_size) > self.byte_budget
        {
            let Some(oldest) = state.lru.pop_front() else {
                break;
            };
            if let Some(previous) = state.entries.remove(&oldest) {
                state.occupancy_bytes = state.occupancy_bytes.saturating_sub(previous.byte_size);
                state.evictions = state.evictions.saturating_add(1);
                trace!(
                    target: "studiofs_bridge::directory_snapshot_cache_eviction",
                    ino = oldest,
                    "directory snapshot cache eviction"
                );
            }
        }

        state.occupancy_bytes = state.occupancy_bytes.saturating_add(byte_size);
        state.lru.push_back(key);
        state.entries.insert(
            key,
            DirectorySnapshotCacheEntry {
                observation,
                snapshot,
                byte_size,
            },
        );
        true
    }

    /// Count a snapshot build that crossed an invalidation and was not cached.
    pub fn note_stale_build(&self) {
        let mut state = self.state.lock();
        state.invalidations = state.invalidations.saturating_add(1);
        trace!(
            target: "studiofs_bridge::directory_snapshot_cache_invalidation",
            "directory snapshot build crossed an invalidation"
        );
    }

    /// Return the current counters, occupancy, and budgets.
    pub fn snapshot(&self) -> DirectorySnapshotCacheSnapshot {
        let state = self.state.lock();
        DirectorySnapshotCacheSnapshot {
            hits: state.hits,
            misses: state.misses,
            evictions: state.evictions,
            invalidations: state.invalidations,
            occupancy_entries: state.entries.len(),
            occupancy_bytes: state.occupancy_bytes,
            entry_budget: self.entry_budget,
            byte_budget: self.byte_budget,
        }
    }

    fn prepare_namespace_epoch(state: &mut DirectorySnapshotCacheState<T, O>, epoch: u64) -> bool {
        match state.last_namespace_epoch {
            None => {
                state.last_namespace_epoch = Some(epoch);
                true
            }
            Some(last) if epoch == last => true,
            Some(last) if epoch < last => false,
            Some(_) => {
                let invalidated = state.entries.len();
                state.invalidations = state.invalidations.saturating_add(invalidated as u64);
                state.entries.clear();
                state.lru.clear();
                state.occupancy_bytes = 0;
                if invalidated != 0 {
                    trace!(
                        target: "studiofs_bridge::directory_snapshot_cache_invalidation",
                        count = invalidated,
                        "directory snapshot cache invalidation"
                    );
                }
                state.last_namespace_epoch = Some(epoch);
                true
            }
        }
    }

    fn touch_lru(lru: &mut VecDeque<u64>, key: &u64) {
        Self::remove_lru(lru, key);
        lru.push_back(*key);
    }

    fn remove_lru(lru: &mut VecDeque<u64>, key: &u64) {
        if let Some(index) = lru.iter().position(|candidate| candidate == key) {
            lru.remove(index);
        }
    }
}
